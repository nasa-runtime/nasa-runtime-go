package naws

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxSourceIncarnation = "340282366920938463463374607431768211455"

// NormalizeSourceIncarnation 业务作用：按数据路由的数值协议解释来源代际，供发布、解析和节点目录共用。
// 参数说明：
// - value：可能包含前导加号与零的十进制来源代际。
// 返回：非零 u128 范围内无前导零的标准十进制数及 true。非法或超出范围时没有可用代际。
func NormalizeSourceIncarnation(value string) (string, bool) {
	value = strings.TrimPrefix(value, "+")
	if !validIncarnation(value) {
		return "", false
	}
	value = trimLeadingZeros(value)
	if len(value) > len(maxSourceIncarnation) ||
		len(value) == len(maxSourceIncarnation) && value > maxSourceIncarnation {
		return "", false
	}
	return value, true
}

// AcceptSourceIncarnation 业务作用：由控制与数据面共用目录对实际来源完成代际围栏和存活刷新。
// 参数说明：
// - node：由入口按其权限规则接受的逻辑来源节点。
// - incarnation：来源声明的十进制实例代际。
// 返回：首次、相同或较新的有效实例为 true。较新实例撤销旧订阅，较旧实例和非法输入不更新目录。
func (r *NodeRegistry) AcceptSourceIncarnation(node, incarnation string) bool {
	if r == nil || r.nodes == nil || strings.TrimSpace(node) == "" ||
		!utf8.ValidString(node) || strings.ContainsFunc(node, unicode.IsControl) {
		return false
	}
	normalized, ok := NormalizeSourceIncarnation(incarnation)
	if !ok {
		return false
	}
	// 复用控制面同一目录的原子围栏。只有仍具现行代际的来源才可以续期。
	return r.touchFenced(node, normalized, nowMillis())
}

// KafkaSourceFence 业务作用：在服务装配时将其控制面采用的来源代际权威提供给 Kafka 数据路由。
// 参数说明: 无。
// 返回：可在绑定监听前取得的窄化判断。单机返回 nil，集群关闭后的借用判断拒绝记录。
func (s *Server) KafkaSourceFence() func(node, incarnation string) bool {
	if s == nil || s.shared == nil || s.shared.cluster == nil {
		return nil
	}
	cluster := s.shared.cluster
	return func(node, incarnation string) bool {
		// 停止后等待中的回调不能借旧判断更新目录。本节点的回环使用同一来源限制。
		if cluster.shutdown.Load() || node == cluster.localNode {
			return false
		}
		return cluster.nodes.AcceptSourceIncarnation(node, incarnation)
	}
}
