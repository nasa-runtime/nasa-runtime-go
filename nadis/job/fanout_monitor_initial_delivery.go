package job

import "context"

// resumeWatchedFanoutRoot 业务作用：按本次看门确认的原根恢复一个首投批次，再处理当前分片的能力与收件。
// 参数说明：
// - ctx：同一看门轮次的剩余调用期限。
// - layout：读根和分片所用的原私有布局。
// - watched：已经核对的根看门事实。
// - result：累计已确认的首投批次、陈旧观察和能力进展。
// 返回：本轮已确认的进展或明确错误。恢复结果未决时不会继续处理同一原根的其它责任。
func (s *fanoutMonitorState) resumeWatchedFanoutRoot(ctx context.Context, layout *Layout, watched FanoutRootWatchDescription, result *FanoutRootSweepResult) error {
	root, err := layout.ReadFanoutRoot(ctx, watched.FanoutID)
	if err != nil {
		return err
	}
	// 看门后原身份或开放状态可能变化，旧观察不能用于后继分配。
	if !matchesWatchedFanoutRoot(root, watched) {
		result.Stale++
		return nil
	}
	v := root.description
	if v.DeliveryCursor < v.ShardTotal {
		root, err = s.sweepInitialFanoutDelivery(ctx, layout, root, watched, result)
		if err != nil || root == nil {
			return err
		}
	} else {
		stop, err := s.sweepFanoutWaitingHandoff(ctx, root, true, result)
		if err != nil || stop {
			return err
		}
	}
	return s.resumeRootCapabilities(ctx, layout, root, result)
}

// sweepInitialFanoutDelivery 业务作用：为当前已提交根尝试一个原首投批次，并重新确认后续能力扫描的范围。
// 参数说明：
// - ctx：本轮首投跨槽复验、写入及后续读根的剩余期限。
// - layout：原根所在的私有布局。
// - root：同一看门已确认、尚有待发分片的开放根。
// - watched：首次观察的原身份及看门证据。
// - result：累计确认的首次发布、只读采用与陈旧观察。
// 返回：后续可使用的当前根或保留当前交接责任。部分发布及未知结果向上返回，关闭后续扫描。
func (s *fanoutMonitorState) sweepInitialFanoutDelivery(ctx context.Context, layout *Layout, root *FanoutRootRecord,
	watched FanoutRootWatchDescription, result *FanoutRootSweepResult,
) (*FanoutRootRecord, error) {
	var ack *FanoutDeliveryResultDescription
	var err error
	native := root.description.State == FanoutRootWaitingChildren
	if native {
		ack, err = s.profile.ResumeNativeFanoutInitialDelivery(ctx, root)
	} else {
		ack, err = s.profile.ResumeFanoutInitialDelivery(ctx, root)
		if err == ErrFanoutInitialDeliveryContract {
			// 仅明确不适用原 Go 账时进入共同原生合同。原生入口独立复验持久原等待和首投证据。
			native = true
			ack, err = s.profile.ResumeNativeFanoutInitialDelivery(ctx, root)
		}
	}
	switch err {
	case nil:
		if ack.Code == FanoutDeliveryAdopted {
			result.InitialDeliveryAdopted++
		} else {
			result.InitialDeliveryBatches++
		}
	case ErrFanoutInitialDeliveryContract:
		return root, nil
	case ErrFanoutInitialDeliveryHandoff:
		_, waitErr := s.sweepFanoutWaitingHandoff(ctx, root, native, result)
		return nil, waitErr
	case ErrFanoutInitialDeliveryStale:
		// 先读当前游标区分另一写者已发布和原根仍待普通槽交接，两个路径均不重放本次请求。
	case ErrFanoutDeliveryRejected:
		if ack == nil || (ack.Code != FanoutDeliveryIntentMismatch && ack.Code != FanoutDeliveryStateMismatch &&
			ack.Code != FanoutDeliveryDeadlineExpired) {
			return nil, err
		}
	default:
		return nil, err
	}
	current, readErr := layout.ReadFanoutRoot(ctx, watched.FanoutID)
	if readErr != nil {
		return nil, readErr
	}
	if !matchesWatchedFanoutRoot(current, watched) {
		result.Stale++
		return nil, nil
	}
	cursor := current.description.DeliveryCursor
	if err == nil {
		if cursor < ack.NextCursor {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		return current, nil
	}
	if cursor > root.description.DeliveryCursor {
		result.Stale++
		return current, nil
	}
	if err == ErrFanoutInitialDeliveryStale || ack.Code == FanoutDeliveryDeadlineExpired {
		result.AdvanceRequired++
		return nil, nil
	}
	return nil, err
}

// sweepFanoutWaitingHandoff 业务作用：记录当前看门完成的普通等待交接，或保留原退出责任。
// 参数说明：
// - ctx：本轮剩余调用期限。
// - root：当前原桶记录及首投位置。
// - native：是否使用原生普通槽交接合同。
// - result：本轮看门累计。
// 返回：确认交接或应由退出流程推进时本轮停止处理此根。无创建候选时允许继续，其余错误向上保留。
func (s *fanoutMonitorState) sweepFanoutWaitingHandoff(ctx context.Context, root *FanoutRootRecord, native bool, result *FanoutRootSweepResult) (bool, error) {
	waiting, err := s.profile.resumeFanoutRootWaiting(ctx, root, native)
	if err == ErrFanoutInitialDeliveryStale ||
		(err == ErrFanoutRootWaitingRejected && waiting != nil && waiting.description.Code == FanoutRootWaitingDeadlineExpired) {
		result.AdvanceRequired++
		return true, nil
	}
	if err != nil || waiting == nil {
		return false, err
	}
	// 确认普通等待后保留本轮边界，下一轮才使用新等待证据继续分片。
	result.WaitingHandoffs++
	return true, nil
}

// matchesWatchedFanoutRoot 业务作用：确保后续动作仍属于本轮看门所观察的开放根和原调度尝试。
// 参数说明：
// - root：本轮最新读取的物理根，可缺席。
// - watched：已经核对的看门事实。
// 返回：同一原身份且仍开放时为真；状态或身份变化保留给当前控制入口。
func matchesWatchedFanoutRoot(root *FanoutRootRecord, watched FanoutRootWatchDescription) bool {
	if root == nil || root.description == nil {
		return false
	}
	v := root.description
	return v.FanoutID == watched.FanoutID && v.RootRunID == watched.RootRunID && v.RootAttempt == watched.RootAttempt &&
		v.RootJobName == watched.RootJobName && v.RootScheduleShard == watched.RootScheduleShard &&
		(v.State == FanoutRootCommitted || v.State == FanoutRootWaitingChildren)
}
