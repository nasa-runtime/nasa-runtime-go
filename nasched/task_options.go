package nasched

import (
	"context"
	"errors"
	"time"
)

// TaskOptions 固定单项调度的领导资格、实际执行预算与持久认领策略。
type TaskOptions struct {
	Leader  bool          // 为真时以当前本地领导资格作为执行前提。
	Group   string        // 选择已登记的组门禁，缺席则使用默认领导来源。
	Timeout time.Duration // 正值为实际正文的独立期限，零值沿用原调度取消范围。
	Misfire MisfirePolicy // 设为 MisfireClaimOnly 时只认领正常触发的名义时刻。
}

// runWithBudget 业务作用：在真正进入正文时开始独立计时，超时只传播取消并等待实际退出。
// 参数说明：
// - ctx：已取得执行权并保存原调度生命周期的调用范围。
// 返回：原业务结果，任务预算已结束时附带 context.DeadlineExceeded；任何结局都不在正文退出前交付。
func (task *managedTask) runWithBudget(ctx context.Context) error {
	if task.timeout == 0 {
		return task.run(ctx)
	}
	deadline := time.Now().Add(task.timeout)
	attempt, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	err := task.run(attempt)
	// 计时器通知可能晚于实际退出，迟到的正常返回仍不能跨过声明的期限报告成功。
	fate := attempt.Err()
	if fate == context.DeadlineExceeded || fate == nil && !time.Now().Before(deadline) {
		return errors.Join(context.DeadlineExceeded, err)
	}
	return err
}
