package nagrpc

import (
	"google.golang.org/grpc"

	"nasa/nadisc"
)

// retireUnobserved 业务作用：在完整发现集合仍有权威时原子停止过时通道、握手和冷却的再利用。
// 参数说明：
// - allowed：已复验完整快照中的当前候选，调用方持有该观察的权威。
// 返回：需要在发现和池保护范围外物理关闭的通道。已经借用的原流持有真实连接直至退出。
func (s *discoveryPoolState) retireUnobserved(allowed map[discoveryInstanceID]nadisc.Candidate) []*grpc.ClientConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	var closing []*grpc.ClientConn
	for id, entry := range s.entries {
		current, exists := allowed[id]
		if !exists || current != entry.observed {
			// 原成员消失或同址换代，先封闭新借用。运行中的流保留原物理通道。
			if conn := s.retireLocked(entry); conn != nil {
				closing = append(closing, conn)
			}
		}
	}
	for id, failure := range s.failures {
		if current, exists := allowed[id]; !exists || current != failure.observed {
			delete(s.failures, id)
		}
	}
	return closing
}
