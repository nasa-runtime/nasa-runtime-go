package nabudget

import (
	"context"
	"time"
)

// RequestBudget 固定一次请求的绝对期限及取消树，子操作不能延长父期限。
type RequestBudget struct {
	ctx      context.Context    // 向队列、驱动与业务继续传播的同一取消树。
	cancel   context.CancelFunc // 仅取消当前预算及其后代，不取消父请求。
	deadline time.Time          // 启动时冻结的实际最早期限，保留进程内单调时钟信息。
}

// NewRequest 业务作用：在入口冻结有限总期限，继承父取消和更早的父期限。
// 参数说明：
// - parent：上游请求 context，不能为 nil。
// - total：本请求允许的正总时长。
// 返回：请求预算；配置非法时拒绝，父请求已结束时返回对应错误。
func NewRequest(parent context.Context, total time.Duration) (*RequestBudget, error) {
	if parent == nil || total <= 0 {
		return nil, ErrInvalid
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, total)
	deadline, _ := ctx.Deadline()
	return &RequestBudget{
		ctx:      ctx,
		cancel:   cancel,
		deadline: deadline,
	}, nil
}

// Context 业务作用：把固定总期限传递给下游执行，不重新开始计时。
// 参数说明: 无。
// 返回：本预算 context；驱动是否真正中断 I/O 仍须由其接口合同保证。
func (b *RequestBudget) Context() context.Context {
	return b.ctx
}

// Deadline 业务作用：提供冻结的绝对截止点供多个阶段共用。
// 参数说明: 无。
// 返回：创建时裁决的最早期限，不随重试或查询推进。
func (b *RequestBudget) Deadline() time.Time {
	return b.deadline
}

// Check 业务作用：在启动下一项副作用前复验请求是否仍有执行时间。
// 参数说明: 无。
// 返回：有效时为 nil，取消或耗尽时返回对应 context 错误。
func (b *RequestBudget) Check() error {
	if err := b.ctx.Err(); err != nil {
		return err
	}
	if !time.Now().Before(b.deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// Remaining 业务作用：读取整次请求尚可使用的时间，取消后不继续授予时间。
// 参数说明: 无。
// 返回：非负剩余时长；该观察不预留或延长期限。
func (b *RequestBudget) Remaining() time.Duration {
	if b.Check() != nil {
		return 0
	}
	return max(time.Until(b.deadline), 0)
}

// OperationTimeout 业务作用：为一个驱动操作取局部上限与总剩余时间的较小值。
// 参数说明：
// - maximum：该操作允许的正最大时长。
// 返回：剩余预算内的时长；非法上限、取消或耗尽时拒绝，不触发操作。
func (b *RequestBudget) OperationTimeout(maximum time.Duration) (time.Duration, error) {
	if maximum <= 0 {
		return 0, ErrInvalid
	}
	if err := b.Check(); err != nil {
		return 0, err
	}
	remaining := b.Remaining()
	if remaining == 0 {
		if err := b.Check(); err != nil {
			return 0, err
		}
		return 0, context.DeadlineExceeded
	}
	return min(remaining, maximum), nil
}

// Child 业务作用：派生只能缩短父请求期限的独立取消预算。
// 参数说明：
// - maximum：子操作允许的正最大时长。
// 返回：继承父取消的子预算；取消子预算不影响父预算。
func (b *RequestBudget) Child(maximum time.Duration) (*RequestBudget, error) {
	if err := b.Check(); err != nil {
		return nil, err
	}
	return NewRequest(b.ctx, maximum)
}

// Cancel 业务作用：撤销本预算及后代的新操作资格并释放期限计时资源。
// 参数说明: 无。
// 返回：无返回值；不保证忽略 context 的实际工作立即停止。
func (b *RequestBudget) Cancel() {
	b.cancel()
}
