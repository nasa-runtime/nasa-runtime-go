package nafka

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"time"
)

const maxKafkaKDCResponseBytes = 16 << 20

type kafkaKDCDialer struct {
	ctx context.Context
}

type kafkaKDCConn struct {
	net.Conn
	stop        func() bool
	closeOnce   sync.Once
	closeErr    error
	awaitHeader bool
}

type kafkaKDCUDPConn struct {
	*net.UDPConn
	owner *kafkaKDCConn
}

// Dial 业务作用：在单次 Kafka 认证上下文中持有并关闭 Kerberos 的实际网络连接。
// 参数说明：
// - network：票据库为本次交换选择的 TCP 或 UDP 传输。
// - address：本轮选定的 KDC 地址。
// 返回：受取消与正常归还共同约束的连接。失败时不交付任何连接。
func (d kafkaKDCDialer) Dial(network, address string) (net.Conn, error) {
	dialer := net.Dialer{Timeout: 5 * time.Second}
	socket, err := dialer.DialContext(d.ctx, network, address)
	if err != nil {
		return nil, err
	}
	owner := &kafkaKDCConn{Conn: socket}
	// 真实关闭套接字唤醒正在进行的读写；下一次候选拨号仍消费同一个取消范围。
	owner.stop = context.AfterFunc(d.ctx, func() {
		_ = owner.closeTransport()
	})
	if packet, ok := socket.(*net.UDPConn); ok {
		return &kafkaKDCUDPConn{
			UDPConn: packet,
			owner:   owner,
		}, nil
	}
	owner.awaitHeader = true
	return owner, nil
}

// Read 业务作用：在票据库分配 TCP 响应正文前验证完整的 Kerberos 长度头。
// 参数说明：
// - data：首读为 4 字节长度头，后续为票据库接收的正文。
// 返回：原网络读取结果。长度头不完整、为零或超限时拒绝后续读取。
func (c *kafkaKDCConn) Read(data []byte) (int, error) {
	if !c.awaitHeader {
		return c.Conn.Read(data)
	}
	c.awaitHeader = false
	if len(data) != 4 {
		return 0, errKafkaSASLAuthentication
	}
	n, err := io.ReadFull(c.Conn, data)
	if err != nil {
		return n, err
	}
	size := binary.BigEndian.Uint32(data)
	if size == 0 || size > maxKafkaKDCResponseBytes {
		return 0, errKafkaSASLAuthentication
	}
	return n, nil
}

// Close 业务作用：正常完成或取消后归还同一个 KDC 连接，并注销取消回调。
// 参数说明: 无。
// 返回：等待该连接的物理关闭完成后返回本次关闭结果。
func (c *kafkaKDCConn) Close() error {
	c.stop()
	return c.closeTransport()
}

// closeTransport 业务作用：让调用栈与取消回调共用同一份物理关闭责任。
// 参数说明: 无。
// 返回：首次物理关闭的结果，竞争调用等待该关闭结束。
func (c *kafkaKDCConn) closeTransport() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.Conn.Close()
	})
	return c.closeErr
}

// Close 业务作用：保留 UDP 专用读写接口，并与取消方共同归还实际 KDC 套接字。
// 参数说明: 无。
// 返回：原传输已完成关闭后的结果。
func (c *kafkaKDCUDPConn) Close() error {
	return c.owner.Close()
}
