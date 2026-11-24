package job

import (
	"errors"
	"time"
)

var errDispatchReadBackoff = errors.New("nadis/job: dispatch layout read backing off")

type dispatchReadRetry struct {
	budget runtimeControlRetryBudget
	until  time.Time
}

// dispatchReadBackingOff 业务作用：同一 Worker Stream 的排程在取得读取责任后复验退避，拒绝早先已选中的并行轮次越过等待。
// 参数说明：
// - index：当前唯一 reader 的冻结 Worker 下标。
// - now：当前单调时刻，只用于本地轮询节奏。
// 返回：未到下一次读时刻为 true，不读取来源或改变等待预算。
func (s *dispatchLoopState) dispatchReadBackingOff(index int, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return now.Before(s.readRetry[index].until)
}

// finishManagedDispatchRead 业务作用：在原只读失败真实结束且交还 reader 前安排独立 Stream 退避，完整读取后恢复其连续节奏。
// 参数说明：
// - index：当前唯一 reader 所拥有的冻结 Worker 下标。
// - err：固定读前、消费读或静态失败类别，只有明确只读失败可重试。
// 返回：退避已安排时交付私有等待类别，耗尽预算或其它失败保留原错误。窗口内已经发生的失败持续计数。
func (s *dispatchLoopState) finishManagedDispatchRead(index int, err error) error {
	if err != nil && err != ErrDispatchRead {
		return err
	}
	if err == ErrDispatchRead && s.consumer.dispatchReadClosed() {
		return ErrHandlerAdmission
	}
	now := time.Now()
	s.mu.Lock()
	retry := &s.readRetry[index]
	if err == nil {
		retry.budget.delay = 0
		retry.until = time.Time{}
		s.mu.Unlock()
		return nil
	}
	// 在还持有该 Stream 唯一 reader 时发布下一次观察时刻，后续轮次不能抢先读取。
	delay, first := retry.budget.recordFailure(now)
	if delay > 0 {
		retry.until = now.Add(delay)
	}
	s.mu.Unlock()
	if delay == 0 {
		// 预算已耗尽，交还 reader 前先保留原失败并关闭准入，避免另一 worker 抢发新一轮。
		s.recordDispatchLoopError(err)
		s.stopDispatchLoop(false)
		return err
	}
	if first {
		layout := s.consumer.catalog.profile.layout
		jobLogger.Warn("RedisJob dispatch read backing off", "source_id", layout.source.id, "layout_id", layout.id,
			"loop_id", s.id, "operation", "dispatch_read")
	}
	return errDispatchReadBackoff
}
