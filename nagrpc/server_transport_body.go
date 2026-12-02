package nagrpc

import (
	"encoding/binary"
	"io"
	"sync"
)

type grpcRequestBody struct {
	body        io.ReadCloser
	permit      chan bool
	closed      chan struct{}
	closeOnce   sync.Once
	closeErr    error
	maximum     uint32
	reservation *callReservation
	limits      StreamMessageLimits
	received    directionBudget
	prefix      [5]byte
	prefixBytes int
	remaining   uint32
	accounted   uint64
	reading     bool
	oversized   bool
	single      bool
	delivered   bool
}

// Read 业务作用：在向解码协程交付 gRPC 数据前执行线上的累计额度和实际在途权重。
// 参数说明：
// - destination：gRPC 当前可接收的协议字节缓冲。
// 返回：分段交付同一消息。仅有前缀时不预占消息体，超限时保留可观察的原拒绝。
func (b *grpcRequestBody) Read(destination []byte) (int, error) {
	if len(destination) == 0 {
		return 0, nil
	}
	if b.oversized {
		<-b.closed
		return 0, io.ErrClosedPipe
	}
	if !b.reading {
		if b.single && b.delivered {
			// 一元请求和服务端流必须由对端半关闭。检查 EOF 时只读取一个字节，拒绝额外消息而不申请第二个解码缓冲。
			n, err := b.body.Read(destination[:1])
			if n != 0 {
				return 0, io.ErrUnexpectedEOF
			}
			return 0, err
		}
		// 只读取已有 Recv 责任的消息，避免后续消息在业务申请之前消耗额度。
		select {
		case <-b.closed:
			return 0, io.ErrClosedPipe
		case b.single = <-b.permit:
		}
		b.reading, b.prefixBytes, b.accounted = true, 0, 0
	}
	if b.prefixBytes < len(b.prefix) {
		n, err := b.body.Read(destination[:min(len(destination), len(b.prefix)-b.prefixBytes)])
		b.prefixBytes += copy(b.prefix[b.prefixBytes:], destination[:n])
		if b.prefixBytes == len(b.prefix) {
			b.remaining = binary.BigEndian.Uint32(b.prefix[1:])
			b.reading = b.remaining != 0
			b.oversized = b.remaining > b.maximum
			b.delivered = !b.reading
			if !b.oversized {
				if failure := b.received.add(uint64(b.remaining), b.limits.MaxReceivedMessages, b.limits.MaxReceivedBytes, errStreamReceivedMessages, errStreamReceivedBytes); failure != nil {
					b.reservation.rejectWireMessage(failure)
					return 0, io.ErrUnexpectedEOF
				}
				if b.remaining == 0 && !b.charge(0) {
					return 0, io.ErrUnexpectedEOF
				}
			}
		}
		return n, err
	}
	n, err := b.body.Read(destination[:min(len(destination), int(b.remaining))])
	b.remaining -= uint32(n)
	b.reading = b.remaining != 0
	b.delivered = !b.reading
	if n != 0 && !b.charge(n) {
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

// charge 业务作用：按本次实际读取量保留消息体，并在交付压缩消息最后一段以前预留解压空间。
// 参数说明：
// - n：刚从当前 HTTP/2 正文读取且尚未送给 gRPC 的字节数。
// 返回：原额度可覆盖当前缓冲才继续，失败时不交付新字节。
func (b *grpcRequestBody) charge(n int) bool {
	b.accounted += uint64(n)
	required := b.accounted
	// 解压需要同时持有压缩输入和最多一条解码输出。只有完整消息能开始解压。
	if b.remaining == 0 && b.prefix[0] == 1 {
		required += uint64(b.maximum)
	}
	if err := b.reservation.replaceReceiveBytes(required); err != nil {
		b.reservation.rejectWireMessage(err)
		return false
	}
	return true
}

// Close 业务作用：解除等待额度与阻塞读，并归还原 HTTP/2 正文占用。
// 参数说明: 无。
// 返回：原正文首次关闭的结果，可由取消回调与 gRPC 并发调用。
func (b *grpcRequestBody) Close() error {
	b.closeOnce.Do(func() {
		close(b.closed)
		b.closeErr = b.body.Close()
	})
	return b.closeErr
}
