package nafka

import (
	"maps"
	"slices"
)

// SourceLayout 描述固定来源的业务主题、物理生产容量和组身份规则。
type SourceLayout struct {
	Topics                 []string
	ProducerLimits         map[string]ProducerLaneLimits
	ExplicitLaneCapacities map[string]bool
	consumerGroups         consumerGroupDefaults
}

// Layout 业务作用：在来源构造前提供与实际装配相同的业务范围和容量核对视图。
// 参数说明: 无。
// 返回：独立的主题与 lane 约束。无效配置返回错误，不创建客户端。
func (c SourceConfig) Layout() (SourceLayout, error) {
	plan, err := planSource(c)
	if err != nil {
		return SourceLayout{}, err
	}
	return plan.layout(), nil
}

// Layout 业务作用：为接管原客户端的组件提供已经冻结的主题与实际通道约束。
// 参数说明: 无。
// 返回：当前来源的独立视图，不暴露连接或安全材料；来源已经退役时拒绝新装配。
func (s *Source) Layout() (SourceLayout, error) {
	if s == nil || s.state == nil || s.state.admission.Load() {
		return SourceLayout{}, ErrClosed
	}
	layout := s.state.layout
	layout.Topics = slices.Clone(layout.Topics)
	layout.ProducerLimits = maps.Clone(layout.ProducerLimits)
	layout.ExplicitLaneCapacities = maps.Clone(layout.ExplicitLaneCapacities)
	return layout, nil
}

// DefaultConsumerGroup 业务作用：交付原固定默认组，供独立协议角色核对是否会争用原位点。
// 参数说明: 无。
// 返回：来源原默认组；没有声明时为空。
func (l SourceLayout) DefaultConsumerGroup() string {
	return l.consumerGroups.group
}

// ResolvedConsumerGroup 业务作用：沿用实际来源的默认组和广播身份规则，解析协议应使用的精确组名。
// 参数说明：
// - consumer：指定原组名或广播作用域的声明。
// 返回：Kafka 使用的确切组名；不合法或互斥的声明返回错误。
func (l SourceLayout) ResolvedConsumerGroup(consumer ConsumerConfig) (string, error) {
	return consumer.resolveGroup(l.consumerGroups)
}

// layout 业务作用：从同一冻结计划生成纯拓扑视图，用于连接前后的一致校验。
// 参数说明: 无。
// 返回：按主题名称排序的范围、有效容量及显式声明，没有连接参数和认证材料。
func (p sourcePlan) layout() SourceLayout {
	return SourceLayout{
		Topics:                 slices.Sorted(maps.Keys(p.topics)),
		ProducerLimits:         p.producerLimits(),
		ExplicitLaneCapacities: maps.Clone(p.laneExplicit),
		consumerGroups:         p.consumerGroups,
	}
}

// producerLimits 业务作用：按物理 lane 交付已经合并来源继承值的预算。
// 参数说明: 无。
// 返回：该计划的完整独立容量表，包含默认生产通道。
func (p sourcePlan) producerLimits() map[string]ProducerLaneLimits {
	limits := make(map[string]ProducerLaneLimits, len(p.lanes))
	for name, lane := range p.lanes {
		limits[name] = ProducerLaneLimits{
			MaxRecords:     lane.MaxRecords,
			MaxBytes:       lane.MaxBytes,
			MaxRecordBytes: lane.MaxRecordBytes,
		}
	}
	return limits
}
