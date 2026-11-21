package job

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

const (
	maxFanoutSubscriptionFrame = 64 * 1024
	MaxFanoutSignalBytes       = 128
)

type fanoutSubscriptionWire struct {
	net.Conn
	lane       *fanoutSubscriptionLane
	reader     *bufio.Reader
	pending    []byte
	subscribed atomic.Bool
	closeMu    sync.Mutex
	closed     bool
}

type fanoutSubscriptionReadGuard struct {
	net.Conn
	session *fanoutSubscriptionState
}

type fanoutSubscriptionFrame struct {
	raw    []byte
	nodes  int
	reader *bufio.Reader
}

// newFanoutSubscriptionWire 业务作用：在SDK分配回复材料前限制整帧RESP2输入，保持通知接收内存有界。
// 参数说明：
// - conn：本桶唯一一次拨号得到的原连接。
// - lane：保存原频道、模式和失效责任的私有桶通道。
// 返回：不额外拨号的协议边界包装，原连接关闭错误仍可重试。
func newFanoutSubscriptionWire(conn net.Conn, lane *fanoutSubscriptionLane) *fanoutSubscriptionWire {
	return &fanoutSubscriptionWire{
		Conn: conn,
		lane: lane,
		reader: bufio.NewReaderSize(&fanoutSubscriptionReadGuard{
			Conn:    conn,
			session: lane.session,
		}, 16*1024),
	}
}

// Read 业务作用：底层读取即刻报告连接失效，包含有数据同时EOF的边界，不允许迟到数据复活Ready。
// 参数说明：
// - p：固定预算内的接收缓冲区。
// 返回：原读取结果；任何错误先关闭代次，之后才向上层报告。
func (g *fanoutSubscriptionReadGuard) Read(p []byte) (int, error) {
	n, err := g.Conn.Read(p)
	if err != nil {
		g.session.invalidate("transport")
	}
	return n, err
}

// Read 业务作用：只将整帧已验证材料交给SDK，畸形数组和巨量长度头不能先触发SDK分配或类型断言。
// 参数说明：
// - p：SDK提供的有限接收缓冲区。
// 返回：完整合法帧的分段字节；非法RESP、错误模式/频道、超预算正文先永久关闭代次再返回固定错误。
func (w *fanoutSubscriptionWire) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(w.pending) == 0 {
		frame := fanoutSubscriptionFrame{reader: w.reader}
		value, err := frame.read(0)
		if err != nil || w.subscribed.Load() && !w.valid(value) {
			w.lane.session.invalidate("protocol")
			return 0, ErrFanoutSubscriptionUnavailable
		}
		w.pending = frame.raw
	}
	n := copy(p, w.pending)
	w.pending = w.pending[n:]
	return n, nil
}

// Write 业务作用：保留原SDK命令编码，在任何短写或错误出现时先撤销当前代次。
// 参数说明：
// - p：SDK已编码的初始化或订阅监督命令。
// 返回：实际写入结果；不重发、拼接替代命令或将短写解释为成功。
func (w *fanoutSubscriptionWire) Write(p []byte) (int, error) {
	n, err := w.Conn.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		w.lane.session.invalidate("transport")
	}
	return n, err
}

// Close 业务作用：在SDK关闭或重连前先永久撤销本代，并保留关闭未定物理连接供显式重试。
// 参数说明: 无。
// 返回：原Close成功或明确已关闭才记完成；失败不抹除原连接，也不把SDK后续幂等成功当作物理关闭证据。
func (w *fanoutSubscriptionWire) Close() error {
	w.lane.session.invalidate("transport")
	w.closeMu.Lock()
	defer w.closeMu.Unlock()
	if w.closed {
		return nil
	}
	err := w.Conn.Close()
	if err == nil || errors.Is(err, net.ErrClosed) {
		w.closed = true
		return nil
	}
	return ErrFanoutSubscriptionCleanup
}

// valid 业务作用：限制已初始化连接只承载原模式、原频道的精确订阅帧，避免SDK丢失message/smessage差异。
// 参数说明：
// - value：已在固定帧预算内解码的RESP2材料。
// 返回：正确ACK、消息或健康回执形状时true；额外字段、取消订阅、错误模式或频道一律拒绝。
func (w *fanoutSubscriptionWire) valid(value any) bool {
	items, ok := value.([]any)
	if !ok || len(items) < 2 {
		return false
	}
	kind, ok := items[0].(string)
	if !ok {
		return false
	}
	if kind == "pong" {
		payload, ok := items[1].(string)
		return len(items) == 2 && ok && payload == "nasa-runtime-go"
	}
	if len(items) != 3 {
		return false
	}
	channel, ok := items[1].(string)
	if !ok || channel != w.lane.bucket.Channels[0] && channel != w.lane.bucket.Channels[1] {
		return false
	}
	command := strings.ToLower(w.lane.bucket.SubscribeCommand)
	if kind == command {
		count, ok := items[2].(int64)
		return ok && (count == 1 || count == 2)
	}
	message := "message"
	if command == "ssubscribe" {
		message = "smessage"
	}
	payload, ok := items[2].(string)
	return kind == message && ok && len(payload) <= MaxFanoutSignalBytes && utf8.ValidString(payload)
}

// line 业务作用：在读取RESP长度及类型头时施加固定行预算，不让无换行输入无界增长。
// 参数说明: 无。
// 返回：包含类型前缀但不含CRLF的头；最多1024字节且须完整CRLF，原始材料仍计整帧预算。
func (f *fanoutSubscriptionFrame) line() (string, error) {
	start := len(f.raw)
	for len(f.raw)-start <= 1024 && len(f.raw) < maxFanoutSubscriptionFrame {
		b, err := f.reader.ReadByte()
		if err != nil {
			return "", err
		}
		f.raw = append(f.raw, b)
		if b == '\n' {
			if len(f.raw)-start < 3 || f.raw[len(f.raw)-2] != '\r' {
				return "", ErrFanoutSubscriptionUnavailable
			}
			return string(f.raw[start : len(f.raw)-2]), nil
		}
	}
	return "", ErrFanoutSubscriptionUnavailable
}

// read 业务作用：在申请bulk或array内存之前验证长度、节点总数及嵌套深度，控制不可信发布输入。
// 参数说明：
// - depth：当前RESP聚合嵌套深度，最多八层。
// 返回：单个有界RESP2值及完整原始帧；任何超预算、未知类型或截断整体拒绝。
func (f *fanoutSubscriptionFrame) read(depth int) (any, error) {
	f.nodes++
	if depth > 8 || f.nodes > 128 {
		return nil, ErrFanoutSubscriptionUnavailable
	}
	line, err := f.line()
	if err != nil || len(line) == 0 {
		return nil, ErrFanoutSubscriptionUnavailable
	}
	switch line[0] {
	case '+', '-':
		return line[1:], nil
	case ':':
		return strconv.ParseInt(line[1:], 10, 64)
	case '$', '*':
		n, e := strconv.ParseInt(line[1:], 10, 64)
		if e != nil || n < -1 {
			return nil, ErrFanoutSubscriptionUnavailable
		}
		if n == -1 {
			return nil, nil
		}
		if line[0] == '$' {
			if n > int64(maxFanoutSubscriptionFrame-len(f.raw)-2) {
				return nil, ErrFanoutSubscriptionUnavailable
			}
			start := len(f.raw)
			f.raw = append(f.raw, make([]byte, int(n)+2)...)
			if _, e := io.ReadFull(f.reader, f.raw[start:]); e != nil || f.raw[len(f.raw)-2] != '\r' || f.raw[len(f.raw)-1] != '\n' {
				return nil, ErrFanoutSubscriptionUnavailable
			}
			return string(f.raw[start : len(f.raw)-2]), nil
		}
		if n > int64(128-f.nodes) {
			return nil, ErrFanoutSubscriptionUnavailable
		}
		values := make([]any, int(n))
		for i := range values {
			values[i], err = f.read(depth + 1)
			if err != nil {
				return nil, err
			}
		}
		return values, nil
	default:
		return nil, ErrFanoutSubscriptionUnavailable
	}
}
