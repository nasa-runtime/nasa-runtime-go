package namigrate_pgsql

import (
	"context"
	"sync"
	"time"

	"nasa/natx"
)

type lockBudget struct {
	ctx      context.Context
	cancel   context.CancelFunc
	expire   context.CancelFunc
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
	return newPhaseBudget(parent, started, timeoutMS, nil)
}

// newPhaseBudget 业务作用：为一段实际工作设置单次附加期限，超时可同时撤销原SQL会话而正常结束只关闭子context。
// 参数说明：
// - parent：全程保留的原父预算。
// - started：本阶段入口固定时刻。
// - timeoutMS：已验证的阶段预算，零不追加截止。
// - onExpire：仅在附加期限耗尽时调用的内部会话取消能力，可为空。
// 返回：正常停止不会取消原会话；过期取消与已开始回调的实际退出均可同步观察。
func newPhaseBudget(parent context.Context, started time.Time, timeoutMS uint64, onExpire context.CancelFunc) *lockBudget {
	ctx, cancel := context.WithCancel(parent)
	b := &lockBudget{
		ctx:    ctx,
		cancel: cancel,
	}
	b.expire = func() {
		cancel()
		if onExpire != nil {
			onExpire()
		}
	}
	if timeoutMS != 0 {
		b.deadline = started.Add(time.Duration(timeoutMS) * time.Millisecond)
		b.done = make(chan struct{})
		b.timer = time.AfterFunc(time.Until(b.deadline), func() {
			defer close(b.done)
			b.expire()
		})
	}
	return b
}

// finish 业务作用：在阶段确认或失败收尾时停止附加期限，避免迟到timer取消随后已退出该阶段的工作。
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
				b.expire()
			}
		}
	})
	return b.expired
}

// acquireLock 业务作用：在原物理backend上竞争与既有迁移实例相同的会话锁，取消后不重试其它连接。
// 参数说明：
// - ctx：包含唯一取池及取锁阶段预算的原scope。
// - session：原来源独占会话。
// - key：固定数据库及精确schema计算的稳定锁域。
// - pid：进入会话时核实的backend身份。
// 返回：原backend明确取得锁才nil；竞争等待保留同一预算，身份变化或取消立即拒绝。
func acquireLock(ctx context.Context, session *natx.Session, key, pid int64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var acquired bool
		var actualPID int64
		if err := session.Scan("SELECT pg_catalog.pg_try_advisory_lock($1),pg_catalog.pg_backend_pid()", []any{key}, &acquired, &actualPID); err != nil {
			return err
		}
		if actualPID != pid {
			// backend发生变化时原锁权威不可复验，不能继续读取另一节点上的历史并开放业务。
			return ErrAuthority
		}
		if acquired {
			return nil
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// advisoryLockKey 业务作用：保持数据库与schema的跨进程锁域，使不同语言迁移实例相互排斥。
// 参数说明：
// - database：原生服务器确认的数据库名。
// - schema：已验证且精确引用的受管schema。
// 返回：稳定FNV-1a有符号64位键，不使用进程随机hash或本地编号。
func advisoryLockKey(database, schema string) int64 {
	hash := uint64(0xcbf29ce484222325)
	for _, part := range []string{
		"nasa-runtime:namigrate-pgsql:v1\x00",
		database,
		"\x00",
		schema,
	} {
		for i := range len(part) {
			hash ^= uint64(part[i])
			hash *= 0x100000001b3
		}
	}
	return int64(hash)
}
