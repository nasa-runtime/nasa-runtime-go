package napp

import (
	"context"
	"sync"
)

type httpServerRequests struct {
	mu     sync.Mutex
	active int
	sealed bool
	idle   chan struct{}
}

// admit 登记仍拥有原共享准入的 HTTP 请求。
//
// 业务作用：请求处理责任独立于套接字的关闭，已结束的连接不能替仍执行的 Go 代码归还依赖。
// 参数说明: 无。
// 返回：当前仍开放时记录一次实际请求；摘流后返回 ErrClosed。
func (requests *httpServerRequests) admit() error {
	requests.mu.Lock()
	defer requests.mu.Unlock()
	if requests.sealed {
		return ErrClosed
	}
	requests.active++
	return nil
}

// seal 停止新增请求并保留仍在运行的原责任。
//
// 业务作用：只有当前调用数已归零时才允许等待方确认实际退出。
// 参数说明: 无。
// 返回：关闭后续接流，零在途时发布 idle。
func (requests *httpServerRequests) seal() {
	requests.mu.Lock()
	defer requests.mu.Unlock()
	requests.sealed = true
	if requests.active == 0 {
		close(requests.idle)
	}
}

// release 归还原处理函数及其 defer 和日志的真实调用责任。
//
// 业务作用：停止后的最后实际退出才能使应用继续关闭依赖。
// 参数说明: 无。
// 返回：当前在途计数减少，全部归还后通知一次。
func (requests *httpServerRequests) release() {
	requests.mu.Lock()
	defer requests.mu.Unlock()
	requests.active--
	if requests.sealed && requests.active == 0 {
		close(requests.idle)
	}
}

// waitHTTPCompletion 在原停机时间内确认 HTTP 相关责任实际退出。
//
// 业务作用：已经确认完成的原阶段可以释放；观察超时仍保留其它未结束的责任。
// 参数说明:
//   - ctx：此次停止的原预算。
//   - done：仅在实际工作退出后关闭的通道。
//
// 返回：观察到确切完成时返回 nil，预算耗尽且尚未完成时返回原取消原因。
func waitHTTPCompletion(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}
