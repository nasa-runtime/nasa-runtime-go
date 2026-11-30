package napp

import (
	"encoding/binary"
	"sync"
)

const (
	http2FrameHeaderBytes  = 9
	http2GoAwayPrefixBytes = 8
	http2GoAwayFrameType   = 7
)

type http2ConnectionOutcome struct {
	mu           sync.Mutex
	header       [http2FrameHeaderBytes]byte
	headerRead   int
	remaining    int
	goAwayRead   int
	goAwayPrefix [http2GoAwayPrefixBytes]byte
	reported     bool
}

// Write 发送实际套接字字节并观察 HTTP/2 连接级错误。
//
// 业务作用：只采用服务器已写出的错误 GOAWAY 作为协议引擎终止连接的证据，普通 stream 取消不增加计数。
// 参数说明:
//   - data：标准协议引擎或已取得接管权的宿主写入的原字节。
//
// 返回：原套接字接受的字节数和错误，观察不会修改线上数据。
func (conn *ownedHTTPConnection) Write(data []byte) (int, error) {
	outcome := conn.h2Output.Load()
	if outcome == nil {
		return conn.Conn.Write(data)
	}
	// 按物理写入顺序观察帧。先交给原套接字，未写出的正文不构成分帧或终止证据。
	outcome.mu.Lock()
	defer outcome.mu.Unlock()
	written, err := conn.Conn.Write(data)
	if !outcome.reported && outcome.observe(data[:written]) {
		outcome.reported = true
		conn.recordProtocolFailure()
	}
	return written, err
}

// observe 在写入边界之间追踪固定 HTTP/2 帧头及 GOAWAY 的错误码。
//
// 业务作用：识别真实连接级错误，跨分段保持帧位置，不解析或保留请求、响应及调试正文。
// 参数说明:
//   - data：同一原 TCP 连接已按顺序接受的服务器字节。
//
// 返回：第一次观察到非零 GOAWAY 错误码时为 true，其余传输继续按原分帧处理。
func (outcome *http2ConnectionOutcome) observe(data []byte) bool {
	for len(data) > 0 {
		if outcome.headerRead < len(outcome.header) {
			taken := copy(outcome.header[outcome.headerRead:], data)
			outcome.headerRead += taken
			data = data[taken:]
			if outcome.headerRead < len(outcome.header) {
				return false
			}
			outcome.remaining = int(outcome.header[0])<<16 | int(outcome.header[1])<<8 | int(outcome.header[2])
			outcome.goAwayRead = len(outcome.goAwayPrefix)
			if outcome.header[3] == http2GoAwayFrameType && outcome.remaining >= len(outcome.goAwayPrefix) {
				outcome.goAwayRead = 0
			}
		}
		step := min(len(data), outcome.remaining)
		if outcome.goAwayRead < len(outcome.goAwayPrefix) {
			outcome.goAwayRead += copy(outcome.goAwayPrefix[outcome.goAwayRead:], data[:step])
			// 只采用连接级终止证据；正常 GOAWAY 和后续调试字节继续按原帧跳过。
			if outcome.goAwayRead == len(outcome.goAwayPrefix) && binary.BigEndian.Uint32(outcome.goAwayPrefix[4:]) != 0 {
				return true
			}
		}
		data = data[step:]
		outcome.remaining -= step
		if outcome.remaining == 0 {
			outcome.headerRead = 0
		}
	}
	return false
}
