package job

type fanoutCleanupRootField struct {
	name   string
	length int64
}

// fanoutCleanupBaseRootCandidates 业务作用：交付分批回收共同控制字段白名单，调用方按原私有来源补充各自的有界账本字段。
// 参数说明: 无。
// 返回：独立公共字段切片；不枚举Redis HASH、读取正文或授予任一取消域的回收权。
func fanoutCleanupBaseRootCandidates() []string {
	return []string{
		"fanoutId",
		"rootRunId",
		"rootAttempt",
		"snapshotId",
		"snapshotPayload",
		"workerName",
		"contractRevision",
		"schemaId",
		"wireCodec",
		"shardTotal",
		"fanoutReceiptTimeoutMs",
		"fanoutReceiptMaxRetries",
		"failurePolicy",
		"createTimeoutMs",
		"rootJobName",
		"rootScheduleShard",
		"schedulerQualifier",
		"protocolVersion",
		"beginIntentDigest",
		"rootPrepareIntentDigest",
		"state",
		"createdAt",
		"createDeadlineAt",
		"nextWatchAt",
		"createdShardCount",
		"deliveryCursor",
		"capabilityCursor",
		"successCount",
		"failedCount",
		"deadCount",
		"skippedCount",
		"cancelledCount",
		"shardPlanDigest",
		"shardPlanBatchSize",
		"shardPlanBatchCount",
		"shardPlanPayloadBytes",
		"commitIntentDigest",
		"commitPreparedAt",
		"committedAt",
		"commitEventId",
		"cancelReason",
		"cancelCursor",
		"cancelIntentDigest",
		"cancelProtectedAt",
		"cancelActionRevision",
		"cancelActionPendingDigest",
		"cancelActionCompletedDigest",
		"cancelActionStartedAt",
		"cancelActionCompletedAt",
		"cancelActionStart",
		"cancelActionCount",
		"cancelActionNextCursor",
		"cancelActionNextWatchAt",
		"cancelActionCancelled",
		"cancelActionSignalled",
		"cancelFinalizationIntentDigest",
		"cancelFinalizationStartedAt",
		"cancelFinalizationCompletedDigest",
		"cancelFinalizationCompletedAt",
		"cancelFinalizationEventId",
		"finishedAt",
		"expireAt",
		"reconciliationIntentDigest",
		"reconciliationStartedAt",
		"reconciliationRootObservedAt",
		"reconciliationRootHandoffDigest",
		"reconciliationProofWindowMillis",
		"reconciledAt",
		"reconciliationCompletedDigest",
		"reconciliationCompletedAt",
		"cleanupIntentDigest",
		"cleanupStartedAt",
		"cleanupCompletedAt",
		"cleanupAttemptToken",
		"cleanupRuntimeDigest",
		"cleanupProofDigest",
		"cleanupCursor",
		"cleanupBatchIndex",
		"cleanupBatchStart",
		"cleanupBatchCount",
		"cleanupBatchPendingDigest",
		"cleanupBatchCompletedDigest",
		"cleanupBatchCompletedAt",
	}
}

// parseFanoutCleanupRootFields 业务作用：先冻结完整控制字段的名称和长度边界，后批不能用不受限读取或部分前缀代替真实已知确认。
// 参数说明：
// - raw：桶回执中的有序名称与长度二元组，不包含字段正文。
// - candidates：由原私有计划派生的固定完整白名单。
// - maximumFields：本取消域的固定字段额度，仅允许全物理1280或原创建账6144。
// 返回：完整私有边界及true；歧义、错型、未知、重复、超量或合计超过32MiB时返回false，不交付前缀或产生持久副作用。
func parseFanoutCleanupRootFields(raw any, candidates []string, maximumFields int) ([]fanoutCleanupRootField, bool) {
	if maximumFields != 1280 && maximumFields != 6144 {
		return nil, false
	}
	allowed := make(map[string]bool, len(candidates))
	for _, name := range candidates {
		allowed[name] = true
	}
	rows, ok := raw.([]any)
	if !ok || len(rows) == 0 || len(rows) > maximumFields {
		return nil, false
	}
	fields := make([]fanoutCleanupRootField, 0, len(rows))
	previous := ""
	var used int64
	for _, raw := range rows {
		pair, ok := raw.([]any)
		if !ok || len(pair) != 2 {
			return nil, false
		}
		name, nameOK := pair[0].(string)
		text, textOK := pair[1].(string)
		if !nameOK || !textOK || len(text) == 0 || len(text) > 16 || len(name) == 0 || len(name) > 128 || name <= previous || !allowed[name] {
			return nil, false
		}
		for _, c := range []byte(name) {
			if c != ':' && c != '_' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
				return nil, false
			}
		}
		length, err := runRecordInteger(text)
		if err != nil || length > int64(MaxFanoutCancelFinalizationBytes)-used {
			return nil, false
		}
		used += length
		fields = append(fields, fanoutCleanupRootField{
			name:   name,
			length: length,
		})
		previous = name
	}
	return fields, true
}
