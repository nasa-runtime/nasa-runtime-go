package namigrate

import (
	"context"
	"sync"
	"time"
)

type lockBudget struct {
	ctx      context.Context
	cancel   context.CancelFunc
	deadline time.Time
	timer    *time.Timer
	done     chan struct{}
	once     sync.Once
	expired  bool
}

// newLockBudget 业务作用：让取池、目标核实和取锁共用从入口开始的单次期限，并允许取锁后撤销附加截止。
// 参数说明：
// - parent：全程保留的原父取消与期限。
// - started：门禁入口固定时刻。
// - timeoutMS：已经验证的锁阶段毫秒预算，零不追加截止。
// 返回：只有附加计时器可停止的派生context，不用新的预算替换父期限。
func newLockBudget(parent context.Context, started time.Time, timeoutMS uint64) *lockBudget {
	ctx, cancel := context.WithCancel(parent)
	b := &lockBudget{
		ctx:    ctx,
		cancel: cancel,
	}
	if timeoutMS != 0 {
		b.deadline = started.Add(time.Duration(timeoutMS) * time.Millisecond)
		b.done = make(chan struct{})
		b.timer = time.AfterFunc(time.Until(b.deadline), func() {
			defer close(b.done)
			cancel()
		})
	}
	return b
}

// finish 业务作用：在取锁确认或失败收尾时停止附加期限，避免迟到timer取消随后只读阶段。
// 参数说明: 无。
// 返回：本附加期限已耗尽时true；停止与已开始的取消回调同步完成，可重复调用，不延长父context。
func (b *lockBudget) finish() bool {
	b.once.Do(func() {
		if b.timer != nil {
			if !b.timer.Stop() {
				// 已进入取消的计时回调必须实际退出，不能把停止返回值当作随后context仍有效的证据。
				<-b.done
			}
			b.expired = !time.Now().Before(b.deadline)
			if b.expired {
				b.cancel()
			}
		}
	})
	return b.expired
}
