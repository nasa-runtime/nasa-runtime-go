package natxsqlite

import (
	"context"
	"time"

	"nasa/internal/nasqlscope"
)

type borrowContext struct {
	context.Context
	parent   context.Context
	deadline time.Time
}

// Value 业务作用：保留受管取消树的内部身份，同时传播宿主追踪值，避免子context绕开本域取消监督。
// 参数说明：
// - key：宿主或标准库查询的context键。
// 返回：受管context已有值优先，否则查询原宿主；不把私有借用标记交给可变父context裁决。
func (c borrowContext) Value(key any) any {
	if value := c.Context.Value(key); value != nil {
		return value
	}
	return c.parent.Value(key)
}

// Deadline 业务作用：传播借用开始时固定的总截止点，派生context不能续期连接资格。
// 参数说明: 无。
// 返回：原绝对期限和true。
func (c borrowContext) Deadline() (time.Time, bool) {
	return c.deadline, true
}

// Err 业务作用：在原生之外核对原宿主取消与固定期限，宿主错误材料不会进入组件日志或原生回调。
// 参数说明: 无。
// 返回：nil或固定取消/期限；来源撤权经受管取消树表达。
func (c borrowContext) Err() error {
	if err := normalizedDataSourceContext(c.parent); err != nil {
		return err
	}
	if !time.Now().Before(c.deadline) {
		return context.DeadlineExceeded
	}
	return c.Context.Err()
}

// bindContext 业务作用：为借用建立唯一有界取消监督，来源停止和资格封闭无需同步进入宿主context函数。
// 参数说明：
// - parent：原宿主context，仅在业务同步边界查询其方法。
// - done：进入借用时捕获的原取消通知。
// 返回：固定期限及私有标记的context；封闭必须等监督真实退出，不能把取消通知当成回调已退出。
func (s *borrowState) bindContext(parent context.Context, done <-chan struct{}) context.Context {
	inner, cancel := context.WithDeadline(context.Background(), s.deadline)
	s.watchDone = make(chan struct{})
	s.ctx = context.WithValue(borrowContext{
		Context:  inner,
		parent:   parent,
		deadline: s.deadline,
	}, borrowKey{}, s)
	s.ctx = nasqlscope.Mark(s.ctx, nasqlscope.SQLite, s.refuseForeignScope)
	go func() {
		defer close(s.watchDone)
		defer forwardBudgetStop(s.deadline, cancel)
		select {
		case <-inner.Done():
		case <-done:
		case <-s.source.stopped:
		case <-s.stopped:
		case <-s.revoked:
		}
	}()
	return s.ctx
}

// forwardBudgetStop 业务作用：将预算外部的停止通知转给私有取消树，保留绝对期限耗尽的身份。
// 参数说明：
// - deadline：创建该取消树时冻结的绝对期限。
// - cancel：私有标准 context 的取消函数。
// 返回：期限内立即撤销资格，期限到达后由原计时器发布 DeadlineExceeded。
func forwardBudgetStop(deadline time.Time, cancel context.CancelFunc) {
	// 多层监督可能与同一时刻的计时器同时唤醒，此时普通取消会遮蔽期限原因。
	if time.Now().Before(deadline) {
		cancel()
	}
}
