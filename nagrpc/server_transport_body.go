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
	prefix      [5]byte
	prefixBytes int
	remaining   uint32
	reading     bool
	oversized   bool
	single      bool
	delivered   bool
}

// Read 业务作用：在实际 RPC 已取得一条消息的接收预约后，才向 gRPC 的请求读取协程交付该消息。
// 参数说明：
// - destination：gRPC 当前可接收的协议字节缓冲。
// 返回：只读一个已获准的消息边界。超长消息只交付前缀，让原解码器裁决，取消可解除等待。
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
		// 取走一条真实预约后才能从 HTTP/2 正文取走数据和归还流控，防止预读绕过共享消息额度。
		select {
		case <-b.closed:
			return 0, io.ErrClosedPipe
		case b.single = <-b.permit:
		}
		b.reading, b.prefixBytes = true, 0
	}
	if b.prefixBytes < len(b.prefix) {
		n, err := b.body.Read(destination[:min(len(destination), len(b.prefix)-b.prefixBytes)])
		b.prefixBytes += copy(b.prefix[b.prefixBytes:], destination[:n])
		if b.prefixBytes == len(b.prefix) {
			b.remaining = binary.BigEndian.Uint32(b.prefix[1:])
			b.reading = b.remaining != 0
			b.oversized = b.remaining > b.maximum
			b.delivered = !b.reading
		}
		return n, err
	}
	n, err := b.body.Read(destination[:min(len(destination), int(b.remaining))])
	b.remaining -= uint32(n)
	b.reading = b.remaining != 0
	b.delivered = !b.reading
	return n, err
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
