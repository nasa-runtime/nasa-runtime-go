package job

import "strings"

// parseCreatingCleanupBatchReply 业务作用：整体解释创建取消本批进度、独立分类、原归属及完整根控制见证，畸形前缀不能结清可能已发生的物理删除。
// 参数说明：
// - raw：一次真实桶动作的完整回执，不格式化任意动态值。
// - request：入口在I/O前已冻结的原私有批次，不能保留可被回调替换的公开wrapper。
// - previous：入口冻结的真实前批或同批已知确认；首批首次发送为nil。
// - finalFields：原私有计划派生的最终49字段控制模板，保留原独立缺席、账本来源并限定完整结束时允许保留的字段名。
// 返回：完整已知成功或封闭拒绝；形状、范围、时序、标记、根见证、逐成员归属或已知历史不同整体Unknown。不重发、补控制、延长保留期或清除旧未知。
func parseCreatingCleanupBatchReply(raw any, request *FanoutCreatingCancelCleanupBatchRequest, previous *fanoutCreatingCleanupPrevious, finalFields map[string]string) (*FanoutCreatingCancelCleanupBatchResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 17 || request == nil || request.state == nil {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	code, err := ParseFanoutCancelCleanupCode(name)
	if err != nil {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	if code == FanoutCancelCleanupRefused {
		if len(fields) != 2 {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		reason, ok := fields[1].(string)
		if !ok || len(reason) > 32 {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		refusal, err := ParseFanoutCancelReconciliationCode(reason)
		if err != nil || refusal <= FanoutCancelReconciliationRootRejected {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		return &FanoutCreatingCancelCleanupBatchResult{description: &FanoutCreatingCancelCleanupBatchResultDescription{
			Code:        code,
			RefusalCode: refusal,
		}}, ErrFanoutCancelCleanupRejected
	}
	plan := request.state
	old := plan.cleanup.description.Confirmation
	if code == FanoutCancelCleanupNotDue {
		if len(fields) != 3 {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		var times [2]int64
		for index := range times {
			text, ok := fields[index+1].(string)
			if !ok || len(text) == 0 || len(text) > 16 {
				return nil, ErrFanoutCreatingCancelCleanupUnknown
			}
			times[index], err = runRecordInteger(text)
			if err != nil {
				return nil, ErrFanoutCreatingCancelCleanupUnknown
			}
		}
		if times[0] != old.ExpireAt || times[1] < old.RedisNow || times[1] >= times[0] || previous != nil {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		return &FanoutCreatingCancelCleanupBatchResult{description: &FanoutCreatingCancelCleanupBatchResultDescription{
			Code:     code,
			ExpireAt: times[0],
			RedisNow: times[1],
		}}, ErrFanoutCancelCleanupRejected
	}
	batch := request.description
	if len(fields) != 17 || fields[1] != plan.intent || fields[2] != batch.IntentDigest {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	var numbers [10]int64
	for index := range numbers {
		text, ok := fields[index+3].(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		numbers[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
	}
	total := plan.cleanup.description.ShardTotal
	if numbers[0] != int64(batch.Index) || numbers[1] != int64(batch.Start) || numbers[2] != int64(batch.Count) ||
		numbers[3] != int64(batch.Start+batch.Count) || numbers[4] != int64(total) || numbers[5] < old.RedisNow ||
		numbers[5] < old.ExpireAt || numbers[6] < numbers[5] || numbers[7] != old.ExpireAt || numbers[8] < numbers[6] ||
		numbers[9] > 1 || (numbers[9] == 1) != (numbers[3] == int64(total)) ||
		code == FanoutCancelCleanupOK && numbers[6] != numbers[8] {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	view := FanoutCreatingCancelCleanupBatchResultDescription{
		Code:              code,
		PlanIntentDigest:  plan.intent,
		BatchIntentDigest: batch.IntentDigest,
		Index:             batch.Index,
		Start:             batch.Start,
		Count:             batch.Count,
		PhysicalCount:     batch.PhysicalCount,
		AbsentCount:       batch.AbsentCount,
		NextCursor:        int32(numbers[3]),
		ShardTotal:        total,
		StartedAt:         numbers[5],
		BatchCompletedAt:  numbers[6],
		ExpireAt:          numbers[7],
		RedisNow:          numbers[8],
		Completed:         numbers[9] == 1,
	}
	if previous == nil {
		if batch.Index != 0 || code == FanoutCancelCleanupOK && view.StartedAt != view.BatchCompletedAt ||
			code == FanoutCancelCleanupAdopted && !view.Completed {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
	} else {
		prior := previous.description
		if previous.confirmed == nil || previous.confirmed.plan != plan || view.StartedAt != prior.StartedAt || view.RedisNow < prior.RedisNow {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		if prior.Index == batch.Index {
			expected := prior
			expected.Code, expected.RedisNow = code, view.RedisNow
			if code != FanoutCancelCleanupAdopted || view != expected {
				return nil, ErrFanoutCreatingCancelCleanupUnknown
			}
		} else if prior.Index+1 != batch.Index || prior.NextCursor != batch.Start || prior.Completed || view.BatchCompletedAt < prior.RedisNow {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
	}
	digest, ok := fields[13].(string)
	if !ok || len(digest) != 40 || strings.Trim(digest, "0123456789abcdef") != "" {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	candidates, candidateErr := fanoutCreatingCleanupRootCandidates(plan)
	if candidateErr != nil {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	rootFields, validFields := parseFanoutCleanupRootFields(fields[14], candidates, creatingCleanupMaximumRootFields)
	if !validFields {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	ownership, validOwnership := parseCreatingCleanupOwnership(fields[15], fields[16], plan, view.Completed)
	if !validOwnership {
		return nil, ErrFanoutCreatingCancelCleanupUnknown
	}
	ownershipDigest := fields[16].(string)
	if previous != nil && !view.Completed {
		known := previous.confirmed
		if ownershipDigest != known.ownershipDigest || len(ownership) != len(known.ownership) {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		for index, value := range ownership {
			if value != known.ownership[index] {
				return nil, ErrFanoutCreatingCancelCleanupUnknown
			}
		}
	}

	// 完整结束不能保留旧载荷或半批控制字段；字段范围仍由原计划模板限定，不从当前HASH自选投影。
	if view.Completed {
		if len(finalFields) != 49 || len(rootFields) != len(finalFields) {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		for _, field := range rootFields {
			if _, exists := finalFields[field.name]; !exists {
				return nil, ErrFanoutCreatingCancelCleanupUnknown
			}
		}
	}
	if previous != nil && previous.description.Index == batch.Index {
		known := previous.confirmed
		if digest != known.rootDigest || len(rootFields) != len(known.rootFields) {
			return nil, ErrFanoutCreatingCancelCleanupUnknown
		}
		for index, field := range rootFields {
			if field != known.rootFields[index] {
				return nil, ErrFanoutCreatingCancelCleanupUnknown
			}
		}
	}
	batch.Keys = append([]string{}, batch.Keys...)
	batch.Members = append([]FanoutCreatingCancelCleanupMember{}, batch.Members...)
	return &FanoutCreatingCancelCleanupBatchResult{
		description: &view,
		confirmed: &fanoutCreatingCleanupBatchConfirmation{
			plan:            plan,
			batch:           batch,
			rootDigest:      digest,
			rootFields:      rootFields,
			ownership:       ownership,
			ownershipDigest: ownershipDigest,
		},
	}, nil
}
