package job

import (
	"context"
	"time"
)

// watchStart 业务作用：在领取、载荷准备及确认日志期间独立限制旧节点和初始窗口，迟到授予不能重新开放业务。
// 参数说明：
// - rpc：原领取预算及其提示窗口归属。
// 返回：调用方停止观察或权威已保护且诊断真实退出后结束；尚无确定授予时只关门，不因等待取消猜测持久Unknown。
func (c *fanoutHandlerCall) watchStart(rpc context.Context) {
	defer close(c.startDone)
	timer := time.NewTicker(25 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case <-c.startStop:
			return
		case <-timer.C:
			c.startMu.Lock()
			deadline := c.startDeadline
			// 与 RESP 编码同步检查原提示到期及发送进度，等待连接的旧提示不能停止仍有权威的节点。
			oldSignal := c.fromSignalLoop && c.nodeDeadline.Before(deadline) &&
				fanoutSignalPreflightError(rpc, ErrLayoutContext) == ErrFanoutHandlerAuthority &&
				(c.startWrite == nil || !c.startWrite.writing.Load())
			c.startMu.Unlock()
			if oldSignal && c.registryAuthorityError() == nil {
				return
			}
			if !time.Now().Before(deadline) || c.nodeAuthorityError() != nil {
				// 先关闭业务和后续完成权，再取消等待及诊断；Source真实命令仍由原调用保留到实际退出。
				c.stopAuthority()
				c.startRPCStop()
				c.executor.observeFanoutHandlerFailure(ErrFanoutHandlerAuthority)
				return
			}
		}
	}
}

// joinStartWatch 业务作用：等待领取阶段独立观察及诊断真实退出，再进入业务或释放物理责任。
// 参数说明: 无。
// 返回：没有观察者时无操作；有观察者时等待其真实结束，重复调用安全，不从RPC取消推断日志已经返回。
func (c *fanoutHandlerCall) joinStartWatch() {
	if c.startDone != nil {
		c.startStopOnce.Do(func() {
			close(c.startStop)
		})
		<-c.startDone
	}
}
