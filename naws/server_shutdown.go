package naws

import (
	"context"
	"errors"
)

// ShutdownContext 业务作用：撤销业务入口并允许多个宿主观察同一次真实排干。
// 参数说明：
// - ctx：本次观察的取消范围；等待结束不取消服务自己的收尾责任。
// 返回：实际连接、处理任务和集群完成退出时成功，或返回本次等待错误。
func (rs *RunningServer) ShutdownContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("socket shutdown context is required")
	}
	// 撤销接入后再等待，已取得责任的任务仍归原网络和集群持有。
	rs.Shutdown()
	rs.join.Do(func() {
		go rs.drain()
	})
	select {
	case <-rs.drained:
		return nil
	case <-ctx.Done():
		// 观察的期限与实际完成同时可见时，以已经归还的责任为准。
		select {
		case <-rs.drained:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// drain 业务作用：在停止新增任务后等待现有网络、连接和集群任务真实退出。
// 参数说明: 无。
// 返回：无返回值。最后一个内部任务退出后才通知所有等待者。
func (rs *RunningServer) drain() {
	rs.shared.tasks.Wait()
	if cluster := rs.shared.cluster; cluster != nil {
		cluster.wait()
	}
	close(rs.drained)
}
