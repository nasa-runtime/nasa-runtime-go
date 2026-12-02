package nagrpc

import (
	"context"
	"crypto/tls"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"nasa/internal/http2server"
)

// serveConnection 业务作用：在已经计入监听器容量的 TCP 上运行原凭证握手与 HTTP/2 连接生命周期。
// 参数说明：
// - raw：当前监听器拥有的实际 TCP 连接，包含接入与停机资格。
// 返回：传输和握手已退出。仍在执行的 gRPC 处理器通过自己的预约继续持有调用责任。
func (s *serverState) serveConnection(raw *acceptedConnection) {
	defer s.transports.Done()
	defer raw.Close()
	limits := s.config.Connections
	// TLS 与 HTTP/2 前言共用一个实际握手期限，收到合法 SETTINGS 后才可解除。
	if err := raw.SetDeadline(time.Now().Add(limits.HandshakeTimeout)); err != nil {
		return
	}
	connection, identity, err := s.credentials.ServerHandshake(raw)
	if err != nil {
		return
	}
	defer connection.Close()
	transportContext, endTransport := context.WithCancelCause(context.Background())
	defer endTransport(errRPCTransportLost)
	ctx := peer.NewContext(context.WithValue(transportContext, acceptedConnectionKey{}, raw), &peer.Peer{
		Addr:      raw.address,
		LocalAddr: raw.LocalAddr(),
		AuthInfo:  identity,
	})
	var tlsState *tls.ConnectionState
	if verified, ok := identity.(credentials.TLSInfo); ok {
		tlsState = &verified.State
	}
	serve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 只将真实握手的身份传给 grpc-go，HTTP/2 的 :scheme 不具有认证意义。
		r.TLS = tlsState
		s.serveRPCRequest(w, r)
	})
	conf := s.config.HTTP2.transportConfig(limits, func() error {
		return s.markConnectionReady(raw)
	})
	conf.OnConnectionEnd = func() {
		endTransport(errRPCTransportLost)
	}
	driver := http2server.New(&http.Server{
		Handler:     http2server.LimitSendBuffer(serve, int(s.config.HTTP2.MaxSendBufferSize)),
		IdleTimeout: limits.IdleTimeout,
	}, conf)
	done := make(chan struct{})
	go func() {
		defer close(done)
		driver.ServeConn(ctx, connection)
	}()
	var age <-chan time.Time
	if limits.MaxAge != 0 {
		jitter := limits.MaxAge / 10
		timer := time.NewTimer(limits.MaxAge - jitter + rand.N(2*jitter))
		defer timer.Stop()
		age = timer.C
	}
	select {
	case <-done:
		return
	case <-s.stopping:
		// 停机资格由监听器撤销，期限监督负责关闭在途或未完成握手的连接。
		driver.SetKeepAlivesEnabled(false)
		<-done
	case <-age:
		// 达到年龄时先发送 GOAWAY；只有已接纳的流可以继续直到原宽限结束。
		driver.SetKeepAlivesEnabled(false)
		timer := time.NewTimer(limits.EvictionGrace)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			_ = raw.Close()
			<-done
		}
	}
}

// serveRPCRequest 业务作用：在读取消息前获得真实连接、方法、身份和解码容量，再交给生成服务的 gRPC 处理链。
// 参数说明：
// - out：当前 HTTP/2 流的响应出口。
// - request：已由连接解码并保留真实身份的请求头与受控正文。
// 返回：原处理链正常结束或交付拒绝，尚未分派的预约在请求退出时归还。
func (s *serverState) serveRPCRequest(out http.ResponseWriter, request *http.Request) {
	media := request.Header.Get("Content-Type")
	if request.Method != http.MethodPost || !isGRPCContentType(media) {
		s.rpc.ServeHTTP(out, request)
		return
	}
	ctx := request.Context()
	if value := request.Header.Get("Grpc-Timeout"); value != "" {
		duration, ok := parseWireTimeout(value)
		if !ok {
			// 无法确认的期限不能先消耗方法速率与解码容量，由标准处理链交付协议错误。
			s.rpc.ServeHTTP(out, request)
			return
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, duration)
		defer cancel()
	}
	admitted, err := s.checkTransportAdmission(ctx, &tap.Info{FullMethodName: request.RequestURI})
	if err != nil {
		writeRPCRejection(out, media, status.Convert(err))
		return
	}
	reservation, _ := admitted.Value(callReservationKey{}).(*callReservation)
	if reservation == nil {
		// 未登记的方法没有读取正文的资格，避免未知路由进入 gRPC 的读取循环。
		writeRPCRejection(out, media, status.New(codes.Unimplemented, "unknown gRPC method"))
		return
	}
	defer reservation.abandon()
	reservation.publishRPCAdmission()
	limits := s.config.RPC.StreamMessages
	if reservation.stream == nil {
		limits.MaxReceivedMessages = 1
		limits.MaxSentMessages = 1
	}
	body := &grpcRequestBody{
		body:        request.Body,
		permit:      make(chan bool, 1),
		closed:      make(chan struct{}),
		maximum:     uint32(s.config.MaxReceiveMessageBytes),
		reservation: reservation,
		limits:      limits,
	}
	reservation.transportBody = body
	response := &grpcResponseWriter{
		ResponseWriter: out,
		pending:        make(chan struct{}, 1),
		reservation:    reservation,
		limits:         limits,
	}
	reservation.transportResponse = response
	if reservation.stream == nil {
		// 一元调用只有一条入站消息，生成入口可以立即读取前缀。共享额度在正文实际到达时取得。
		body.permit <- true
	} else {
		response.accepted = make(chan error, 1)
		// 流的绝对或空闲期限可能先于网络读取结束，取消正文读取才能归还受阻的 RecvMsg。
		stopRead := context.AfterFunc(admitted, func() {
			_ = body.Close()
		})
		defer stopRead()
	}
	// 请求级传输随物理流取消。业务时限由 gRPC 的读取期限和原预约分别执行，仍可发送终态。
	request = request.WithContext(context.WithValue(request.Context(), callReservationKey{}, reservation))
	request.Body = body
	deadline, _ := admitted.Deadline()
	request.Header.Set("Grpc-Timeout", wireTimeout(time.Until(deadline)))
	deadlineApplied := make(chan struct{})
	stopWriteDeadline := context.AfterFunc(admitted, func() {
		defer close(deadlineApplied)
		// 终态需要跟在已经交付的完整消息之后。客户端一直不恢复流控时，限制最后一次网络等待。
		flushGrace := min(s.config.Connections.KeepaliveTimeout, s.config.DrainTimeout)
		_ = http.NewResponseController(out).SetWriteDeadline(time.Now().Add(flushGrace))
	})
	defer func() {
		if !stopWriteDeadline() {
			<-deadlineApplied
		}
	}()
	s.rpc.ServeHTTP(response, request)
	if failure := reservation.messageFailure.Load(); failure != nil {
		// grpc-go 将读错误转写为传输错误，且忽略响应 Write 的返回值。用原额度裁决覆盖本次尾部。
		response.Header().Del("Grpc-Status-Details-Bin")
		setRPCStatusHeaders(response.Header(), status.Convert(failure.err))
		return
	}
	if cause, ok := status.FromError(context.Cause(admitted)); ok && cause != nil &&
		response.Header().Get("Grpc-Status") == strconv.Itoa(int(codes.Canceled)) {
		// 关闭正文会唤醒阻塞解码，最终尾部必须保留先发生的监听期限或业务额度状态。
		setRPCStatusHeaders(response.Header(), cause)
	}
}

// isGRPCContentType 业务作用：在准入前识别 grpc-go 可接收的媒体类型语法。
// 参数说明：
// - media：请求携带的原 Content-Type。
// 返回：使用标准 gRPC 类型或显式子类型时为 true。
func isGRPCContentType(media string) bool {
	const contentType = "application/grpc"
	return media == contentType || strings.HasPrefix(media, contentType+"+") || strings.HasPrefix(media, contentType+";")
}

// rejectInvalidRPCPath 业务作用：在请求目标无法解析为 HTTP 路径时保留生成客户端的固定拒绝语义。
// 参数说明：
// - out：当前流仅用于写出拒绝的响应出口。
// - request：带有原方法和媒体类型的非法请求，不具备正常路由资格。
// 返回：gRPC 调用收到 Unimplemented，其它请求收到 HTTP 400，任何正文均不进入处理链。
func rejectInvalidRPCPath(out http.ResponseWriter, request *http.Request) {
	media := request.Header.Get("Content-Type")
	if request.Method == http.MethodPost && isGRPCContentType(media) {
		writeRPCRejection(out, media, status.New(codes.Unimplemented, "invalid gRPC method path"))
		return
	}
	http.Error(out, "invalid HTTP/2 request path", http.StatusBadRequest)
}

// rejectOversizedRPCHeaders 业务作用：拒绝无法在当前头部额度内建立的 gRPC 请求。
// 参数说明：
// - out：当前 HTTP/2 流的拒绝出口。
// 返回：发出空正文的 HTTP 431，避免为超限请求建立解码和业务责任。
func rejectOversizedRPCHeaders(out http.ResponseWriter, _ *http.Request) {
	out.WriteHeader(http.StatusRequestHeaderFieldsTooLarge)
}

// writeRPCRejection 业务作用：在正文交付前用 gRPC 的仅尾部响应发布真实拒绝状态。
// 参数说明：
// - out：当前 HTTP/2 流的响应出口。
// - media：已校验的 gRPC 媒体类型，用于保持原协商子类型。
// - refusal：原准入或路由拒绝结局。
// 返回：发送无正文的 HTTP 200 与 gRPC 状态，客户端可直接获取 RPC 错误。
func writeRPCRejection(out http.ResponseWriter, media string, refusal *status.Status) {
	header := out.Header()
	header.Set("Content-Type", media)
	setRPCStatusHeaders(header, refusal)
	out.WriteHeader(http.StatusOK)
}

// setRPCStatusHeaders 业务作用：把当前受管调用的固定结局编码成 gRPC 状态字段。
// 参数说明：
// - header：当前响应的头或已经声明的尾部字段。
// - result：经过调用准入或期限处理确定的 gRPC 状态。
// 返回：原字段被同一状态码和其经过百分号编码的消息替换。
func setRPCStatusHeaders(header http.Header, result *status.Status) {
	header.Set("Grpc-Status", strconv.FormatUint(uint64(result.Code()), 10))
	header.Set("Grpc-Message", url.PathEscape(result.Message()))
}

var grpcTimeoutUnits = [...]struct {
	suffix   byte
	duration time.Duration
}{
	{'n', time.Nanosecond},
	{'u', time.Microsecond},
	{'m', time.Millisecond},
	{'S', time.Second},
	{'M', time.Minute},
	{'H', time.Hour},
}

// parseWireTimeout 业务作用：在解码准入前识别 gRPC 客户端给出的相对期限。
// 参数说明：
// - value：线上 grpc-timeout 字段原值。
// 返回：支持的单位及至多八位的数值解析成功时为 true，超出时长表示范围的值按最大时长处理。
func parseWireTimeout(value string) (time.Duration, bool) {
	if len(value) < 2 || len(value) > 9 {
		return 0, false
	}
	digits, err := strconv.ParseUint(value[:len(value)-1], 10, 64)
	if err != nil {
		return 0, false
	}
	const maxDuration = time.Duration(1<<63 - 1)
	for _, unit := range grpcTimeoutUnits {
		if unit.suffix == value[len(value)-1] {
			if digits > uint64(maxDuration/unit.duration) {
				return maxDuration, true
			}
			return time.Duration(digits) * unit.duration, true
		}
	}
	return 0, false
}

// wireTimeout 业务作用：把监听已经核定的剩余处理期限交给实际的 gRPC 解码传输。
// 参数说明：
// - remaining：原预约的实际剩余期限。
// 返回：至多八位并向上取整的 gRPC 超时字段，避免字段精度提前中止解码。
func wireTimeout(remaining time.Duration) string {
	if remaining <= 0 {
		return "0n"
	}
	for _, unit := range grpcTimeoutUnits {
		value := 1 + (remaining-1)/unit.duration
		if value < 100_000_000 {
			return strconv.FormatInt(int64(value), 10) + string(unit.suffix)
		}
	}
	return "99999999H"
}
