package job

// parseFanoutTerminal 业务作用：核对原根绑定与有界终态回执，拒绝计数、保留时间或汇总状态不相容的观察。
// 参数说明：
// - raw：单槽观察的原响应。
// - root：发送前已核对来源、普通根定位及 Fanout 身份的原根投影。
// 返回：可显式读取的终态快照、待重读或待原独立流程处理的固定结果。异常不交付部分证据。
func (s *runtimeProfileState) parseFanoutTerminal(raw any, root *FanoutRootRecordDescription) (*FanoutTerminalRecord, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutRootRecord
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "STALE":
			return nil, ErrFanoutRootSource
		case "COORDINATION":
			return nil, ErrFanoutTerminalCoordination
		default:
			return nil, ErrFanoutRootRecord
		}
	}
	if len(fields) != 11 || fields[0] != "OK" {
		return nil, ErrFanoutRootRecord
	}
	errorType, ok := fields[5].(string)
	if !ok || !validFanoutRootErrorType(errorType) {
		return nil, ErrFanoutRootRecord
	}
	var times [4]int64
	for i := range times {
		value, err := fanoutDueNumber(fields[i+1])
		if err != nil {
			return nil, ErrFanoutRootRecord
		}
		times[i] = value
	}
	now, finished, expiry, reconciled := times[0], times[1], times[2], times[3]
	if finished <= 0 || finished > now || expiry <= finished || expiry != root.ExpireAt || reconciled != 0 && (reconciled < finished || reconciled > now) {
		return nil, ErrFanoutRootRecord
	}
	var counts [5]int32
	var sum int32
	for i := range counts {
		value, err := fanoutDueNumber(fields[i+6])
		if err != nil || value > int64(root.ShardTotal-sum) {
			return nil, ErrFanoutRootRecord
		}
		counts[i] = int32(value)
		sum += counts[i]
	}
	if sum != root.ShardTotal || !fanoutTerminalCountsAgree(root.State, root.CancelReason, counts, sum) {
		return nil, ErrFanoutRootRecord
	}
	return &FanoutTerminalRecord{
		profile: s,
		description: FanoutTerminalDescription{
			Qualifier:         root.Qualifier,
			Namespace:         root.Namespace,
			Bucket:            root.Bucket,
			FanoutID:          root.FanoutID,
			RootRunID:         root.RootRunID,
			RootAttempt:       root.RootAttempt,
			RootJobName:       root.RootJobName,
			RootScheduleShard: root.RootScheduleShard,
			State:             root.State,
			ShardTotal:        root.ShardTotal,
			SuccessCount:      counts[0],
			FailedCount:       counts[1],
			DeadCount:         counts[2],
			SkippedCount:      counts[3],
			CancelledCount:    counts[4],
			CancelReason:      root.CancelReason,
			ErrorType:         errorType,
			FinishedAt:        finished,
			ExpireAt:          expiry,
			ReconciledAt:      reconciled,
			RedisNow:          now,
		},
	}, nil
}

// fanoutTerminalCountsAgree 业务作用：使普通根结果只采用三端共同的五类分片汇总及显式取消优先级。
// 参数说明：
// - state：桶已声明的业务终态。
// - reason：同一根的原取消原因。
// - counts：按成功、失败、耗尽、跳过、取消顺序的物理计数。
// - total：已确认的总分片数。
// 返回：终态与已核对物理结果相容时为 true，显式取消可覆盖已结束的非取消分片。
func fanoutTerminalCountsAgree(state FanoutRootState, reason string, counts [5]int32, total int32) bool {
	if state == FanoutRootCancelled && reason != "" {
		return true
	}
	switch {
	case counts[1] != 0 || counts[2] != 0:
		return state == FanoutRootFailed
	case counts[3] != 0:
		return state == FanoutRootPartialFailed
	case counts[4] == total:
		return state == FanoutRootCancelled
	default:
		return state == FanoutRootSucceeded
	}
}

// validFanoutRootErrorType 业务作用：限制回填采用的根级异常归因为有界线协议代码，业务原因另走取消原因字段。
// 参数说明：
// - value：原根记录独立 errorType 文本。
// 返回：空归因或最多128字节的规范代码为 true，混入任意正文时拒绝。
func validFanoutRootErrorType(value string) bool {
	if len(value) > 128 {
		return false
	}
	for i := range len(value) {
		b := value[i]
		if (b < 'A' || b > 'Z') && (b < '0' || b > '9') && b != '_' {
			return false
		}
	}
	return true
}
