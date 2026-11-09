package nabudget

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"
)

const MaxRequestDuration = 365 * 24 * time.Hour

type requestState struct {
	ctx      context.Context    // 向队列、驱动与业务传播的同一取消树。
	cancel   context.CancelFunc // 只取消本预算及后代，不取消父请求。
	deadline time.Time          // 冻结的最早绝对期限，保留进程内单调时钟信息。
	id       uint64
	parentID uint64
	canceled atomic.Bool
}

// RequestBudget固定一次请求的绝对期限及取消树，值副本共享取消状态，子操作不能延长父期限。
type RequestBudget struct {
	state *requestState
}

// NewRequest 业务作用：在入口冻结有限总期限，继承父取消和更早的父期限。
// 参数说明：
// - parent：上游请求 context，不能为 nil。
// - total：本请求允许的正总时长，超过365天时收敛到365天。
// 返回：请求预算；配置非法时拒绝，父请求已结束时返回对应错误。
func NewRequest(parent context.Context, total time.Duration) (*RequestBudget, error) {
	return newRequest(parent, total, 0)
}

// newRequest 业务作用：创建同一取消树内的有限绝对期限，并在交付前保留计时器和同步观测的责任。
// 参数说明：
// - parent：不可为空的上游context。
// - total：正时长，最大有效365天。
// - parentID：由Child交付的进程内父身份，根预算为零。
// 返回：构造及观测后仍有效的预算；失败或日志异常取消尚未交付的计时器，不输出上游材料。
func newRequest(parent context.Context, total time.Duration, parentID uint64) (*RequestBudget, error) {
	if parent == nil || total <= 0 {
		observeRequestBudget(0, ErrInvalid)
		return nil, ErrInvalid
	}
	if err := parent.Err(); err != nil {
		observeRequestBudget(0, err)
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, min(total, MaxRequestDuration))
	delivered := false
	defer func() {
		if !delivered {
			// 尚未交付的预算不能因同步日志异常而遗留父取消订阅或长期计时器。
			cancel()
		}
	}()
	deadline, _ := ctx.Deadline()
	budget := &RequestBudget{
		state: &requestState{
			ctx:      ctx,
			cancel:   cancel,
			deadline: deadline,
			id:       budgetSequence.Add(1),
			parentID: parentID,
		},
	}
	if err := budget.Check(); err != nil {
		return nil, err
	}
	observeRequestBudget(budget.state.id, nil)
	budgetLogger.Debug("request budget created", "operation", "request_create", "owner_id", budget.state.id, "parent_id", parentID)
	// 构造观察也消费原期限，不能在输出结束后交付已经失效的下一步操作资格。
	if err := budget.Check(); err != nil {
		return nil, err
	}
	delivered = true
	return budget, nil
}

// Context 业务作用：把固定总期限传递给下游执行，不重新开始计时。
// 参数说明: 无。
// 返回：本预算context；nil或零值返回永久取消的context，驱动是否真正中断I/O仍须由其合同保证。
func (b *RequestBudget) Context() context.Context {
	if !b.valid() {
		return invalidRequestContext
	}
	return b.state.ctx
}

// Deadline 业务作用：提供冻结的绝对截止点供多个阶段共用。
// 参数说明: 无。
// 返回：创建时裁决的最早期限，不随重试或查询推进；nil或零值返回零时刻。
func (b *RequestBudget) Deadline() time.Time {
	if !b.valid() {
		return time.Time{}
	}
	return b.state.deadline
}

// Check 业务作用：在启动下一项副作用前复验请求是否仍有执行时间。
// 参数说明: 无。
// 返回：有效时为nil，取消或耗尽返回对应context错误，nil或零值返回ErrInvalid；拒绝通过固定来源有限观察。
func (b *RequestBudget) Check() error {
	if !b.valid() {
		observeRequestBudget(0, ErrInvalid)
		return ErrInvalid
	}
	if err := b.state.ctx.Err(); err != nil {
		observeRequestBudget(b.state.id, err)
		return err
	}
	if !time.Now().Before(b.state.deadline) {
		observeRequestBudget(b.state.id, context.DeadlineExceeded)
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
	return max(time.Until(b.state.deadline), 0)
}

// OperationTimeout 业务作用：为一个驱动操作取局部上限与总剩余时间的较小值。
// 参数说明：
// - maximum：该操作允许的正最大时长。
// 返回：剩余预算内的时长；非法上限、取消或耗尽时拒绝，不触发操作。
func (b *RequestBudget) OperationTimeout(maximum time.Duration) (time.Duration, error) {
	if maximum <= 0 {
		observeRequestBudget(b.OwnerID(), ErrInvalid)
		return 0, ErrInvalid
	}
	if err := b.Check(); err != nil {
		return 0, err
	}
	remaining := max(time.Until(b.state.deadline), 0)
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
	return newRequest(b.state.ctx, maximum, b.state.id)
}

// Cancel 业务作用：撤销本预算及后代的新操作资格并释放期限计时资源。
// 参数说明: 无。
// 返回：无返回值；不保证忽略 context 的实际工作立即停止。
func (b *RequestBudget) Cancel() {
	if !b.valid() {
		return
	}
	// 取消树先失去新操作资格，诊断即使阻塞也不能延后子预算取消。
	b.state.cancel()
	if !b.state.canceled.Swap(true) {
		budgetLogger.Debug("request budget canceled", "operation", "request_cancel", "owner_id", b.state.id)
	}
}

// valid 业务作用：防止空预算退化为无限期背景权限，所有副作用入口共享有效性边界。
// 参数说明: 无。
// 返回：只有完整构造且具有原取消函数与绝对期限时为true，不执行日志或调用上游错误方法。
func (b *RequestBudget) valid() bool {
	return b != nil && b.state != nil && b.state.ctx != nil && b.state.cancel != nil && !b.state.deadline.IsZero()
}

// OwnerID 业务作用：关联当前进程中同一预算及其值副本，不把数值身份作为执行权限。
// 参数说明: 无。
// 返回：构造时固定身份，nil或零值为零。
func (b *RequestBudget) OwnerID() uint64 {
	if !b.valid() {
		return 0
	}
	return b.state.id
}

// ParentID 业务作用：关联Child派生来源，区分子取消与独立根预算。
// 参数说明: 无。
// 返回：原父预算的进程内身份；独立根、nil或零值为零，不代替原context取消树。
func (b *RequestBudget) ParentID() uint64 {
	if !b.valid() {
		return 0
	}
	return b.state.parentID
}

// String 业务作用：避免格式化预算时展开原context携带的业务或凭据材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (b *RequestBudget) String() string {
	return "nabudget.RequestBudget"
}

// GoString 业务作用：避免详细格式化暴露取消树和上游值。
// 参数说明: 无。
// 返回：固定安全摘要。
func (b *RequestBudget) GoString() string {
	return b.String()
}

// LogValue 业务作用：让结构化日志只读取预算安全摘要。
// 参数说明: 无。
// 返回：固定字符串，不访问上游context值。
func (b *RequestBudget) LogValue() slog.Value {
	return slog.StringValue(b.String())
}
