package httpclient

import (
	"bytes"
	"context"
	"io"
	"sync"
)

type requestBody struct {
	mu     sync.Mutex
	reader *bytes.Reader
	closed bool
	done   chan struct{}
}

// newRequestBody 业务作用：为同一冻结正文的单次调用建立独立读取位置及真实关闭观察，不共享游标或复制大正文。
// 参数说明：
// - data：仅由冻结请求持有、整个调用期间不可修改的字节。
// 返回：有限内存读取器；关闭信号由传输按RoundTripper合同交付，不代表远端业务未发生。
func newRequestBody(data []byte) *requestBody {
	return &requestBody{
		reader: bytes.NewReader(data),
		done:   make(chan struct{}),
	}
}

// Read 业务作用：在当前请求关闭前读取自己的正文位置，关闭与读取互斥以保留真实退出边界。
// 参数说明：
// - target：由传输提供的接收缓冲区。
// 返回：读取进度或EOF；关闭后拒绝继续读取，不访问外部存储。
func (b *requestBody) Read(target []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, io.EOF
	}
	return b.reader.Read(target)
}

// Close 业务作用：记录传输已经解除正文读取责任，调用方据此等待请求资源真实退出。
// 参数说明: 无。
// 返回：幂等关闭；先等待正在执行的内存读取结束，再只发布一次关闭信号。
func (b *requestBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		close(b.done)
	}
	return nil
}

// responseReader将总期限和无进度上限应用于每次真实读取，不用新goroutine伪装底层已经退出。
type responseReader struct {
	ctx        context.Context
	reader     io.Reader
	emptyReads int
}

// Read 业务作用：在读边界复验总预算并阻止空读取导致无限忙循环，保留底层Read真实执行责任。
// 参数说明：
// - target：上层有界读取器提供的有限缓冲区。
// 返回：真实读取进度或错误；连续100次零进度返回ErrNoProgress，取消只在读边界生效，不中断尚未返回的底层调用。
func (r *responseReader) Read(target []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	count, err := r.reader.Read(target)
	if count < 0 || count > len(target) {
		return 0, ErrResponse
	}
	if count == 0 && err == nil {
		r.emptyReads++
		if r.emptyReads >= 100 {
			return 0, io.ErrNoProgress
		}
	} else {
		r.emptyReads = 0
	}
	return count, err
}
