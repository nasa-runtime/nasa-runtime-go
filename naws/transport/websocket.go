package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"unicode/utf8"

	"github.com/coder/websocket"
)

const webSocketStateBytes = 16 << 10

var ErrInvalidText = errors.New("transport text message is not valid UTF-8")

// WebSocket 持有一条升级后的标准消息连接，读取与写入各有独立操作责任。
type WebSocket struct {
	conn   *websocket.Conn
	limits Limits
	budget *Budget
	read   sync.Mutex
	write  sync.Mutex

	mu           sync.Mutex
	active       int
	closing      bool
	socketClosed bool
}

// AcceptWebSocket 业务作用：在进行 HTTP 升级时取得 WebSocket 解析所需的固定共享额度。
// 参数说明：
// - response：宿主的 HTTP 升级响应入口。
// - request：已通过宿主路由选择的 HTTP 请求。
// - options：允许的来源、子协议及同步控制帧回调，nil 使用默认策略。
// - limits：应用消息和组装时限；WebSocket 消息不计线上的帧头。
// - budget：可选共享接收预算。启用时仅接受未压缩的消息。
// 返回：独立管理读写责任的连接。容量或配置不合规时升级失败并归还已有额度。
func AcceptWebSocket(response http.ResponseWriter, request *http.Request, options *websocket.AcceptOptions,
	limits Limits, budget *Budget) (*WebSocket, error) {
	if response == nil || request == nil {
		return nil, ErrConfig
	}
	if !limits.valid() || budget != nil && options != nil && options.CompressionMode != websocket.CompressionDisabled {
		http.Error(response, "invalid WebSocket transport configuration", http.StatusInternalServerError)
		return nil, ErrConfig
	}
	// 升级创建协议后端之前取得固定额度，拒绝时不建立新 WebSocket。
	if err := budget.reserve(webSocketStateBytes); err != nil {
		http.Error(response, "WebSocket receive capacity exhausted", http.StatusServiceUnavailable)
		return nil, err
	}
	conn, err := websocket.Accept(response, request, options)
	if err != nil {
		budget.release(webSocketStateBytes)
		return nil, err
	}
	conn.SetReadLimit(int64(limits.MaximumMessage))
	return &WebSocket{
		conn:   conn,
		limits: limits,
		budget: budget,
	}, nil
}

// Receive 业务作用：在单次期限内完成一个标准 WebSocket 文本或二进制消息，增长前预留实际正文容量。
// 参数说明：
// - ctx：调用方本次接收的取消范围。
// 返回：消息类别和需要关闭的拥有型缓冲。协议、容量或期限失败关闭连接，正常关闭返回 io.EOF。
func (w *WebSocket) Receive(ctx context.Context) (websocket.MessageType, *Buffer, error) {
	if ctx == nil {
		return 0, nil, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if !w.read.TryLock() {
		return 0, nil, ErrBusy
	}
	defer w.read.Unlock()
	if !w.beginOperation() {
		return 0, nil, net.ErrClosed
	}
	defer w.finishOperation()
	// 使用同一个组装范围接收全部分片，Ping 和 Pong 不会为应用消息重新计时。
	operation, cancel := context.WithTimeout(ctx, w.limits.AssemblyTimeout)
	defer cancel()
	kind, input, err := w.conn.Reader(operation)
	if err == nil {
		var body *Buffer
		body, err = w.readMessage(input)
		if err == nil {
			if kind != websocket.MessageText || utf8.Valid(body.Bytes()) {
				return kind, body, nil
			}
			_ = body.Close()
			err = ErrInvalidText
		}
	}
	_ = w.Close()
	if errors.Is(err, websocket.ErrMessageTooBig) {
		return 0, nil, ErrFrameLimit
	}
	if code := websocket.CloseStatus(err); code == websocket.StatusNormalClosure || code == websocket.StatusGoingAway {
		return 0, nil, io.EOF
	}
	return 0, nil, err
}

// readMessage 业务作用：在共享额度内增长应用消息的实际分配，接收成功前由当前操作独占。
// 参数说明：
// - input：后端提供的一条消息的顺序字节流。
// 返回：收到消息边界时移交当前分配，失败时归还全部临时额度。
func (w *WebSocket) readMessage(input io.Reader) (*Buffer, error) {
	var data []byte
	owned := false
	defer func() {
		if !owned {
			w.budget.release(cap(data))
		}
	}()
	var first [1]byte
	for {
		if len(data) == cap(data) {
			// 使用固定大小的探针确认消息是否还有字节，完整消息恰好达限时无需再分配。
			_, err := io.ReadFull(input, first[:])
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
			}
			if len(data) == w.limits.MaximumMessage {
				return nil, ErrFrameLimit
			}
			next := min(w.limits.MaximumMessage, max(256, cap(data)*2))
			// 一个增长过程同时拥有新旧两块内存，因此必须在分配新块前证明峰值有额度。
			if err := w.budget.reserve(next); err != nil {
				return nil, err
			}
			grown := make([]byte, len(data)+1, next)
			copy(grown, data)
			grown[len(data)] = first[0]
			w.budget.release(cap(data))
			data = grown
		}
		if len(data) == cap(data) {
			continue
		}
		n, err := input.Read(data[len(data):cap(data)])
		data = data[:len(data)+n]
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	owned = true
	return newBuffer(data, w.budget, cap(data)), nil
}

// WriteBinary 业务作用：在一次写出期限内把协议头和正文作为同一条二进制消息发送。
// 参数说明：
// - ctx：本次消息写出的取消范围。
// - header：应用提供的头部字节。
// - body：正文，调用期间保持稳定。
// 返回：完整消息交给传输之后成功。超过限额在写出前拒绝。
func (w *WebSocket) WriteBinary(ctx context.Context, header, body []byte) error {
	if len(header) > w.limits.MaximumMessage || len(body) > w.limits.MaximumMessage-len(header) {
		return ErrFrameLimit
	}
	return w.send(ctx, websocket.MessageBinary, header, body)
}

// WriteText 业务作用：在同一写出约束内发送一个有效的 UTF-8 文本消息。
// 参数说明：
// - ctx：本次消息写出的取消范围。
// - text：需要写出的 UTF-8 文本。
// 返回：完整消息交给传输之后成功。容量和编码在发送前检查。
func (w *WebSocket) WriteText(ctx context.Context, text string) error {
	if len(text) > w.limits.MaximumMessage {
		return ErrFrameLimit
	}
	if !utf8.ValidString(text) {
		return ErrInvalidText
	}
	return w.send(ctx, websocket.MessageText, []byte(text))
}

// send 业务作用：确保各字节段沿独占写入权完成同一条 WebSocket 消息。
// 参数说明：
// - ctx：调用方的消息写出范围。
// - kind：当前消息的标准二进制或文本类别。
// - segments：按声明顺序写出的原始字节段。
// 返回：包括消息结束标记在内的实际写出结果。部分写出失败结束连接。
func (w *WebSocket) send(ctx context.Context, kind websocket.MessageType, segments ...[]byte) (err error) {
	if ctx == nil {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !w.write.TryLock() {
		return ErrBusy
	}
	defer w.write.Unlock()
	if !w.beginOperation() {
		return net.ErrClosed
	}
	defer w.finishOperation()
	defer func() {
		if err != nil {
			// 无法确认消息结束边界时，关闭连接以防继续写入不完整的消息流。
			_ = w.Close()
		}
	}()
	operation, cancel := context.WithTimeout(ctx, w.limits.WriteTimeout)
	defer cancel()
	output, err := w.conn.Writer(operation, kind)
	if err != nil {
		return err
	}
	for _, segment := range segments {
		if _, err := output.Write(segment); err != nil {
			return err
		}
	}
	return output.Close()
}

// beginOperation 业务作用：在物理连接仍接纳任务时为一次读写取得生命周期权。
// 参数说明: 无。
// 返回：运行中并已登记时为 true；关闭后不再接纳。
func (w *WebSocket) beginOperation() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closing {
		return false
	}
	w.active++
	return true
}

// finishOperation 业务作用：归还当前 WebSocket I/O 尚占有的后端责任。
// 参数说明: 无。
// 返回：无返回值。底层关闭且最后一个 I/O 退出时释放固定后端额度。
func (w *WebSocket) finishOperation() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.active--
	if w.active == 0 && w.socketClosed {
		w.budget.release(webSocketStateBytes)
	}
}

// Close 业务作用：停止接纳新的 WebSocket I/O，并关闭原物理连接。
// 参数说明: 无。
// 返回：底层关闭结果。已移交的消息仍由应用句柄持有，后端额度等实际 I/O 退出才释放。
func (w *WebSocket) Close() error {
	w.mu.Lock()
	if w.closing {
		w.mu.Unlock()
		return net.ErrClosed
	}
	w.closing = true
	w.mu.Unlock()
	err := w.conn.CloseNow()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.socketClosed = true
	if w.active == 0 {
		w.budget.release(webSocketStateBytes)
	}
	return err
}
