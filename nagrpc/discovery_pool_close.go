package nagrpc

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"slices"

	"google.golang.org/grpc"
)

type discoveryInstanceID [sha256.Size]byte

// identifyDiscoveryInstance 业务作用：以完整输入事实标识可复用的连接，保留不同代元数据的区分。
// 参数说明：
// - instance：原发现实例，其元数据在生成期保持稳定。
// 返回：键顺序无关的固定身份。实例主机、元数据条数或总字节超出收录上限时拒绝。
func identifyDiscoveryInstance(instance DiscoveryInstance) (discoveryInstanceID, error) {
	const metadataLimit = 64 << 10
	if len(instance.Host) == 0 || len(instance.Host) > 253 || len(instance.Metadata) > 128 {
		return discoveryInstanceID{}, ErrDiscoveryInstance
	}
	remaining := metadataLimit
	for key, value := range instance.Metadata {
		if len(key) > remaining || len(value) > remaining-len(key) {
			return discoveryInstanceID{}, ErrDiscoveryInstance
		}
		remaining -= len(key) + len(value)
	}
	encoded := make([]byte, 0, metadataLimit-remaining+len(instance.Host)+6+8*len(instance.Metadata))
	encoded = binary.BigEndian.AppendUint16(encoded, instance.Port)
	encoded = appendInstanceIdentityField(encoded, instance.Host)
	for _, key := range slices.Sorted(maps.Keys(instance.Metadata)) {
		encoded = appendInstanceIdentityField(encoded, key)
		encoded = appendInstanceIdentityField(encoded, instance.Metadata[key])
	}
	return sha256.Sum256(encoded), nil
}

// appendInstanceIdentityField 业务作用：用有界长度区分原字段，避免主机或元数据内容通过分隔符歧义共用连接。
// 参数说明：
// - encoded：本次有限的身份缓存。
// - value：已经校验总容量的原字段字节。
// 返回：包含字段长度与正文的身份缓存。
func appendInstanceIdentityField(encoded []byte, value string) []byte {
	encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(value)))
	return append(encoded, value...)
}

// Retire 业务作用：撤销该实例当前连接的复用资格，保留原有借用直至真实退出。
// 参数说明：
// - instance：需要摘除的完整实例事实，包括原元数据。
// 返回：接受摘除后返回 nil，原实例缺失时幂等。等待握手会被取消，立即可关闭的连接在返回前实际关闭。
func (p *DiscoveryPool) Retire(instance DiscoveryInstance) error {
	if p == nil || p.state == nil {
		return ErrDiscoveryPoolOptions
	}
	id, err := identifyDiscoveryInstance(instance)
	if err != nil {
		return err
	}
	s := p.state
	s.mu.Lock()
	var conn *grpc.ClientConn
	if entry := s.entries[id]; entry != nil {
		conn = s.retireLocked(entry)
	} else {
		delete(s.failures, id)
	}
	s.mu.Unlock()
	s.closeConnection(conn)
	return nil
}

// Close 业务作用：撤销本池的新借用并等待期限监督、握手和全部已借用连接真实结束。
// 参数说明：
// - ctx：本次关闭观察的期限，可在超时后继续观察。
// 返回：全部责任结束后返回 nil。取消仅结束此次等待。借用回调不得等待自身所属池关闭。
func (p *DiscoveryPool) Close(ctx context.Context) error {
	if p == nil || p.state == nil || ctx == nil {
		return ErrDiscoveryPoolOptions
	}
	s := p.state
	s.beginClose()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		// 同时可见时以原关闭事实优先，不能把已退休连接报告成仍占用。
		select {
		case <-s.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// beginClose 业务作用：登记唯一收尾过程，关闭新准入并取消原待完成握手。
// 参数说明: 无。
// 返回：新借用已禁止。连接关闭由收尾过程完成，调用方可单独等待退出。
func (s *discoveryPoolState) beginClose() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	// 先关池再逐个摘除，收尾期间不能并发补建已被撤销的连接。
	s.closed = true
	s.signalMonitor()
	var connections []*grpc.ClientConn
	for _, entry := range s.entries {
		if conn := s.retireLocked(entry); conn != nil {
			connections = append(connections, conn)
		}
	}
	clear(s.failures)
	s.mu.Unlock()
	if len(connections) != 0 {
		go func() {
			for _, conn := range connections {
				s.closeConnection(conn)
			}
		}()
	}
}

// retireLocked 业务作用：停止继续借用某连接并收回尚未完成握手的原取消权。
// 参数说明：
// - entry：本池原有开放条目，调用方持有池锁。
// 返回：若可以立即物理关闭，交付唯一连接；在用通道仍留给实际持有者。
func (s *discoveryPoolState) retireLocked(entry *discoveryPoolEntry) *grpc.ClientConn {
	entry.retired = true
	delete(s.entries, entry.id)
	delete(s.failures, entry.id)
	s.signalMonitor()
	if entry.cancel != nil {
		entry.cancel()
	}
	return entry.takeClosingLocked()
}

// takeClosingLocked 业务作用：仅在撤销复用且借用实际归零后交付一次物理关闭权。
// 参数说明: 无。
// 返回：可以关闭时交付原连接，否则返回 nil。调用方持有原池锁。
func (entry *discoveryPoolEntry) takeClosingLocked() *grpc.ClientConn {
	if !entry.retired || entry.users != 0 {
		return nil
	}
	conn := entry.conn
	entry.conn = nil
	return conn
}

// closeConnection 业务作用：在池锁外关闭真实通道，并在关闭调用退出后归还容量。
// 参数说明：
// - conn：已经唯一移交的连接，nil 表示没有可关闭责任。
// 返回：真实关闭退出后登记一次完成。
func (s *discoveryPoolState) closeConnection(conn *grpc.ClientConn) {
	if conn == nil {
		return
	}
	_ = conn.Close()
	s.mu.Lock()
	s.finishLocked()
	s.mu.Unlock()
}

// finishLocked 业务作用：归还完成拨号失败或物理关闭的原计数，并交付最终退役证据。
// 参数说明: 无。
// 返回：原池锁内减少一份责任，只有已关闭且责任全部归还时通知等待者。
func (s *discoveryPoolState) finishLocked() {
	s.remaining--
	if s.monitorDone && s.remaining == 0 {
		close(s.done)
	}
}

// finishMonitor 业务作用：登记期限监督真实退出，避免将连接清零当成池控制责任也已退役。
// 参数说明: 无。
// 返回：原池已开始关闭且连接责任同时为零时，通知所有关闭观察者。
func (s *discoveryPoolState) finishMonitor() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.monitorDone = true
	if s.remaining == 0 {
		close(s.done)
	}
}
