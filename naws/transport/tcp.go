package transport

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

var (
	ErrFrameLimit = errors.New("transport message exceeds frame capacity")
	ErrBusy       = errors.New("transport direction already has an active operation")
)

// Limits 描述一条完整消息及传输操作的固定上限。
type Limits struct {
	MaximumMessage  int
	AssemblyTimeout time.Duration
	WriteTimeout    time.Duration
}

// valid 业务作用：在接管传输前验证帧和单次操作容量。
// 参数说明: 无。
// 返回：单条消息在有效范围内且组装、写出均有正时限时为 true。
func (l Limits) valid() bool {
	return l.MaximumMessage >= 4 && l.MaximumMessage <= 64<<20 &&
		l.AssemblyTimeout > 0 && l.WriteTimeout > 0
}

// TCP 持有一个四字节长度前缀的传输，一个读取者和一个写入者可同时工作。
type TCP struct {
	conn   net.Conn
	limits Limits
	budget *Budget
	read   sync.Mutex
	write  sync.Mutex
}

// NewTCP 业务作用：接管已经由宿主判定为原生 TCP 的物理连接，配置读取与写入边界。
// 参数说明：
// - conn：由宿主独占移交的连接。
// - limits：完整帧包含四字节前缀，组装和写出期限必须为正。
// - budget：与其它传输共用的接收容量；nil 表示独立帧上限。
// 返回：可独立读写的连接。配置无效时归还移交的物理连接。
func NewTCP(conn net.Conn, limits Limits, budget *Budget) (*TCP, error) {
	if conn == nil {
		return nil, ErrConfig
	}
	if !limits.valid() {
		_ = conn.Close()
		return nil, ErrConfig
	}
	return &TCP{
		conn:   conn,
		limits: limits,
		budget: budget,
	}, nil
}

// Receive 业务作用：读取一条拥有完整长度前缀的消息，正文读取前取得共享预算。
// 参数说明：
// - ctx：等待消息和组装时适用的总取消范围。
// 返回：由调用方显式关闭的完整消息。帧边界的 EOF 允许保留写半部，部分读入失败时关闭连接。
func (t *TCP) Receive(ctx context.Context) (result *Buffer, err error) {
	if ctx == nil {
		return nil, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !t.read.TryLock() {
		return nil, ErrBusy
	}
	defer t.read.Unlock()
	stop := context.AfterFunc(ctx, func() {
		_ = t.conn.Close()
	})
	defer func() {
		stop()
		if canceled := ctx.Err(); canceled != nil {
			err = canceled
		}
		if err != nil && !errors.Is(err, io.EOF) {
			_ = result.Close()
			result = nil
			// 无法证明仍在帧边界时关闭传输，避免后续误读半条原消息。
			_ = t.conn.Close()
		}
	}()
	deadline, _ := ctx.Deadline()
	if err := t.conn.SetReadDeadline(deadline); err != nil {
		return nil, err
	}
	var prefix [4]byte
	if _, err := io.ReadFull(t.conn, prefix[:1]); err != nil {
		return nil, err
	}
	// 首字节到达后固定组装截止点，持续碎片不能延长责任，也不能超过调用方期限。
	if err := t.conn.SetReadDeadline(operationDeadline(ctx, t.limits.AssemblyTimeout)); err != nil {
		return nil, err
	}
	if _, err := io.ReadFull(t.conn, prefix[1:]); err != nil {
		return nil, partialFrameError(err)
	}
	size := uint64(binary.BigEndian.Uint32(prefix[:])) + 4
	if size > uint64(t.limits.MaximumMessage) {
		return nil, ErrFrameLimit
	}
	if err := t.budget.reserve(int(size)); err != nil {
		return nil, err
	}
	data := make([]byte, int(size))
	copy(data, prefix[:])
	result = newBuffer(data, t.budget, int(size))
	_, err = io.ReadFull(t.conn, data[4:])
	return result, partialFrameError(err)
}

// WriteBinary 业务作用：按单次截止期限写出原始协议头和正文，保持 TCP 线上字节顺序。
// 参数说明：
// - ctx：写出操作的总取消范围。
// - header：由调用方按实际协议准备的头，包括长度前缀。
// - body：可选正文，调用期间保持稳定。
// 返回：全部字节实际写入连接时成功。参数超额在发送前拒绝，部分写出失败关闭连接。
func (t *TCP) WriteBinary(ctx context.Context, header, body []byte) (err error) {
	if ctx == nil {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(header) > t.limits.MaximumMessage || len(body) > t.limits.MaximumMessage-len(header) {
		return ErrFrameLimit
	}
	if !t.write.TryLock() {
		return ErrBusy
	}
	defer t.write.Unlock()
	stop := context.AfterFunc(ctx, func() {
		_ = t.conn.Close()
	})
	defer func() {
		stop()
		if canceled := ctx.Err(); canceled != nil {
			err = canceled
		}
		if err != nil {
			// 不能在旧帧可能只写出一部分时重新使用同一传输。
			_ = t.conn.Close()
		}
	}()
	if err := t.conn.SetWriteDeadline(operationDeadline(ctx, t.limits.WriteTimeout)); err != nil {
		return err
	}
	segments := net.Buffers{
		header,
		body,
	}
	written, err := segments.WriteTo(t.conn)
	if err == nil && written != int64(len(header)+len(body)) {
		return io.ErrShortWrite
	}
	return err
}

// Close 业务作用：终止当前物理连接的双向读写。
// 参数说明: 无。
// 返回：原连接的关闭结果。此前移交的接收缓冲继续由各自句柄持有。
func (t *TCP) Close() error {
	return t.conn.Close()
}

// partialFrameError 业务作用：将已经进入帧体的 EOF 保留为半帧失败。
// 参数说明：
// - err：已消费帧前缀或正文时底层读取结论。
// 返回：提前断流改为 io.ErrUnexpectedEOF，其余结论原样返回。
func partialFrameError(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// operationDeadline 业务作用：限制当前组装或写出阶段，不扩大调用方的原截止时间。
// 参数说明：
// - ctx：调用方已经授予的操作期限。
// - limit：从本阶段开始允许的最长时长。
// 返回：与调用方期限取早的绝对截止点。
func operationDeadline(ctx context.Context, limit time.Duration) time.Time {
	deadline := time.Now().Add(limit)
	if caller, ok := ctx.Deadline(); ok && caller.Before(deadline) {
		return caller
	}
	return deadline
}
