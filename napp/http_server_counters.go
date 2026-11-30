package napp

import (
	"net/http"
	"sync/atomic"

	"nasa/internal/nawebscope"
)

// HTTPServerMetricsSnapshot 是当前实际 HTTP 请求和 TCP 连接计数的只读快照。
type HTTPServerMetricsSnapshot struct {
	RequestsStarted       uint64
	RequestsCompleted     uint64
	RequestsInFlight      uint64
	ResponsesClientError  uint64
	ResponsesServerError  uint64
	RequestsHTTP1         uint64
	RequestsHTTP2         uint64
	HTTP2RequestsInFlight uint64
	ConnectionsAccepted   uint64
	ConnectionsRejected   uint64
	ConnectionsActive     uint64
	AcceptErrors          uint64
	ConnectionErrors      uint64
}

type httpServerCounters struct {
	started       atomic.Uint64
	completed     atomic.Uint64
	inFlight      atomic.Uint64
	clientErrors  atomic.Uint64
	serverErrors  atomic.Uint64
	http1         atomic.Uint64
	http2         atomic.Uint64
	http2InFlight atomic.Uint64
	accepted      atomic.Uint64
	rejected      atomic.Uint64
	active        atomic.Uint64
	acceptErrors  atomic.Uint64
	connErrors    atomic.Uint64
}

// snapshot 读取原计数器的各项观察值。
//
// 业务作用：只读句柄可以持续读取已关闭的真实数据面，无需保留套接字或访问业务资源。
// 参数说明: 无。
// 返回：各字段的独立快照，高并发下不保证处于同一指令时刻。
func (counters *httpServerCounters) snapshot() HTTPServerMetricsSnapshot {
	return HTTPServerMetricsSnapshot{
		RequestsStarted:       counters.started.Load(),
		RequestsCompleted:     counters.completed.Load(),
		RequestsInFlight:      counters.inFlight.Load(),
		ResponsesClientError:  counters.clientErrors.Load(),
		ResponsesServerError:  counters.serverErrors.Load(),
		RequestsHTTP1:         counters.http1.Load(),
		RequestsHTTP2:         counters.http2.Load(),
		HTTP2RequestsInFlight: counters.http2InFlight.Load(),
		ConnectionsAccepted:   counters.accepted.Load(),
		ConnectionsRejected:   counters.rejected.Load(),
		ConnectionsActive:     counters.active.Load(),
		AcceptErrors:          counters.acceptErrors.Load(),
		ConnectionErrors:      counters.connErrors.Load(),
	}
}

// observeRequest 覆盖监听实际解析出的每个 HTTP 请求。
//
// 业务作用：业务、探针、上下文未匹配及治理拒绝均进入计数。取消和接管时保留实际结束事实。
// 参数说明:
//   - next：包含当前应用挂载前缀和治理的原入口。
//
// 返回：保持原传输写入能力的计数入口，完成与错误按已生成的最终状态累加。
func (counters *httpServerCounters) observeRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		incrementHTTPServerCounter(&counters.started)
		counters.inFlight.Add(1)
		isHTTP2 := request.ProtoMajor == 2
		if isHTTP2 {
			incrementHTTPServerCounter(&counters.http2)
			counters.http2InFlight.Add(1)
		} else {
			incrementHTTPServerCounter(&counters.http1)
		}
		observed, writer := nawebscope.CaptureResponse(output)
		returned := false
		defer func() {
			// 真实处理退出才归还观测中的在途责任，先收到取消不终止仍运行的处理。
			counters.inFlight.Add(^uint64(0))
			if isHTTP2 {
				counters.http2InFlight.Add(^uint64(0))
			}
			status := observed.Status()
			if status == 0 {
				if !returned || observed.TakenOver() || request.Context().Err() != nil {
					return
				}
				status = http.StatusOK
			}
			incrementHTTPServerCounter(&counters.completed)
			if status >= 400 && status < 500 {
				incrementHTTPServerCounter(&counters.clientErrors)
			} else if status >= 500 && status < 600 {
				incrementHTTPServerCounter(&counters.serverErrors)
			}
		}()
		next.ServeHTTP(writer, request)
		returned = true
	})
}

// incrementHTTPServerCounter 推进持续累积的监听计数。
//
// 业务作用：达到整数边界后保持单调，让连续采样不会把进程长时间运行误判为计数器重置。
// 参数说明:
//   - counter：原请求、连接或失败累计量。
//
// 返回：已累加一项，达到上界时保留上界。
func incrementHTTPServerCounter(counter *atomic.Uint64) {
	for {
		value := counter.Load()
		if value == ^uint64(0) || counter.CompareAndSwap(value, value+1) {
			return
		}
	}
}
