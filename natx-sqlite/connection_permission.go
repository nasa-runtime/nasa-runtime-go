package natxsqlite

import (
	"sync"
	"time"
)

type connectionPermission struct {
	mu       sync.Mutex
	sealed   bool
	active   int
	running  sync.WaitGroup
	slot     *transactionCall
	deadline time.Time
	done     <-chan struct{}
}

// begin 业务作用：在宿主context与原SQL门禁前登记本回调许可，封闭后的旧Connection不能借父事务仍活跃取得新SQL权力。
// 参数说明：
// - scope：原同源事务域，只用于活跃许可内先保留容量拒绝，不替换原物理身份。
// 返回：许可活跃且不超64项才登记；Closed不触碰原域，容量拒绝在同锁内保留原域失败。
func (p *connectionPermission) begin(scope *borrowState) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sealed {
		return ErrBorrowClosed
	}
	if p.active >= MaxActiveOperations {
		return scope.refuse(ErrBorrowBusy)
	}
	p.active++
	p.running.Add(1)
	return nil
}

// finish 业务作用：本次Run全部context、SQL和同步日志真实退出后归还许可，封闭等待不能早于日志完成。
// 参数说明: 无。
// 返回：减少原已登记一次责任，不归还父事务的物理连接或提交资格。
func (p *connectionPermission) finish() {
	p.mu.Lock()
	p.active--
	p.running.Done()
	p.mu.Unlock()
}

// seal 业务作用：先永久撤销本回调Connection，再等待已经进入的Run，避免逃逸SQL或旧Reject影响父事务后续使用。
// 参数说明：
// - scope：真实原事务域，未等待工作或异常退出先保留其失败。
// - interrupted：正文是否未正常返回，不能把panic或Goexit当成成功封闭。
// 返回：未等待已登记Run为Unjoined；仍等待实际退出，不以取消或回调结束代替真实完成。
func (p *connectionPermission) seal(scope *borrowState, interrupted bool) error {
	p.mu.Lock()
	p.sealed = true
	pending := p.active != 0
	// 本许可与Reject共享门禁，撤权先于等待；关闭旧许可后不能再对原父事务追加历史操作。
	if pending {
		scope.refuse(ErrBorrowUnjoined)
	} else if interrupted {
		scope.refuse(ErrBorrowInterrupted)
	}
	p.mu.Unlock()
	p.running.Wait()
	if pending {
		return ErrBorrowUnjoined
	}
	return nil
}
