package kafka

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"nasa/nafka"
	"nasa/naws"
)

// RuntimeConfig 将一个长连接节点的控制、数据和死信资源约束纳入同一装配。
type RuntimeConfig struct {
	LocalNode                 string
	ControlGroup              string
	DataGroup                 string
	ControlLane               string
	DataLane                  string
	DeadLetterLane            string
	DeadLetterSuffix          string
	DeadLetterEvidenceBytes   int
	Header                    HeaderConfig
	MaxTargets                int
	Overflow                  FanoutOverflow
	Delivery                  DeliveryPolicy
	ConsumerMaxBytes          int
	MaxAssignmentPartitions   int
	ProtocolHeaderBudgetBytes int
	KafkaQueueBudgetBytes     int64
	ReadyTimeout              time.Duration
	ContractTimeout           time.Duration
	ContractCheckInterval     time.Duration
	ShutdownTimeout           time.Duration
}

// DefaultRuntimeConfig 业务作用：为指定节点提供隔离的控制组和带实例来源的业务接入配置。
// 参数说明：
// - node：部署使用的稳定逻辑节点，组名和线路身份都按原文使用。
// 返回：可按实际主题和来源补齐的配置。数据组默认按节点及 Kafka 广播实例独立派生。
func DefaultRuntimeConfig(node string) RuntimeConfig {
	header := DefaultHeaderConfig()
	header.SourceIdentity = SourceIdentityRequired
	return RuntimeConfig{
		LocalNode:                 node,
		ControlGroup:              "naws-control-" + node,
		ControlLane:               "control",
		DataLane:                  "data",
		DeadLetterLane:            "data",
		Header:                    header,
		ConsumerMaxBytes:          8 << 20,
		MaxAssignmentPartitions:   1024,
		ProtocolHeaderBudgetBytes: 4096,
		KafkaQueueBudgetBytes:     256 << 20,
		ReadyTimeout:              30 * time.Second,
		ContractTimeout:           30 * time.Second,
		ContractCheckInterval:     30 * time.Second,
		ShutdownTimeout:           30 * time.Second,
	}
}

type runtimePlan struct {
	limits    TopicContractLimits
	policy    *HeaderPolicy
	dataGroup string
}

// Validate 业务作用：在连接 broker 前核对双平面的实际身份、物理区隔、容量及死信归属。
// 参数说明：
// - source：声明全部物理 Kafka 通道和允许主题的来源配置。
// - contract：控制、数据和死信主题的完整契约。
// 返回：装配约束满足时成功。配置、主题或容量不合规时拒绝，不构造客户端或改变 broker。
func (c RuntimeConfig) Validate(source nafka.SourceConfig, contract TopicContract) error {
	_, err := c.plan(source, contract)
	return err
}

// plan 业务作用：冻结本次装配实际使用的路由策略、组名及主题容量约束。
// 参数说明：
// - source：原运行体使用的 Kafka 来源配置。
// - contract：各主题角色、大小和管理模式。
// 返回：保留实际身份和管理核对限制的配置。任一约束不成立时没有可启动的部分结果。
func (c RuntimeConfig) plan(source nafka.SourceConfig, contract TopicContract) (runtimePlan, error) {
	if !validHeaderValue(c.LocalNode) || strings.TrimSpace(c.LocalNode) == "" ||
		!validHeaderValue(c.ControlGroup) || nafka.ValidateConsumerGroup(c.ControlGroup) != nil ||
		c.ControlLane == c.DataLane || c.ControlLane == c.DeadLetterLane ||
		c.ReadyTimeout <= 0 || c.ContractTimeout <= 0 || c.ContractCheckInterval < 0 || c.ShutdownTimeout <= 0 ||
		c.ReadyTimeout > time.Duration(math.MaxInt64)-c.ContractTimeout ||
		c.ConsumerMaxBytes <= 0 || c.KafkaQueueBudgetBytes <= 0 ||
		c.MaxTargets < 0 || c.Overflow > OverflowDeadLetter || c.Delivery > BestEffort {
		return runtimePlan{}, nafka.ErrConfig
	}
	if c.Header.SourceIdentity != SourceIdentityRequired {
		// 集群中继必须同时声明节点与代际，否则接收侧无法撤销旧实例的投递权。
		return runtimePlan{}, fmt.Errorf("%w: cluster data requires source identity", nafka.ErrConfig)
	}
	policy, err := NewHeaderPolicy(c.Header)
	if err != nil {
		return runtimePlan{}, err
	}
	dataGroup, err := c.dataGroup(source, contract.Data.Name)
	if err != nil || dataGroup == c.ControlGroup || dataGroup == source.DefaultConsumerGroup {
		// 共用原始 group.id 会在处理规则不同的消费者之间分走分区，并混用实际提交位置。
		return runtimePlan{}, fmt.Errorf("%w: data group must be independent", nafka.ErrConfig)
	}
	laneLimits, err := source.ProducerLimits()
	if err != nil {
		return runtimePlan{}, err
	}
	maxRecordBytes := 0
	for _, name := range []string{c.ControlLane, c.DataLane, c.DeadLetterLane} {
		lane, ok := laneLimits[name]
		if !ok {
			return runtimePlan{}, fmt.Errorf("%w: %q", nafka.ErrLane, name)
		}
		if contract.Management == ValidateOnly {
			explicit := source.Lanes[name]
			if explicit.MaxRecords <= 0 || explicit.MaxBytes <= 0 || explicit.MaxRecordBytes <= 0 {
				return runtimePlan{}, fmt.Errorf("%w: production lane %q requires explicit capacities", nafka.ErrConfig, name)
			}
		}
		maxRecordBytes = max(maxRecordBytes, lane.MaxRecordBytes)
	}
	var budget int64
	for _, lane := range laneLimits {
		budget += int64(lane.MaxBytes)
	}
	evidence, err := c.deadLetterEvidence(contract)
	if err != nil {
		return runtimePlan{}, err
	}
	if budget+2*int64(evidence) > c.KafkaQueueBudgetBytes {
		// 数据与控制组各可持有一份未确认的死信证据。共用生产通道的队列只计一次。
		return runtimePlan{}, fmt.Errorf("%w: producer queues and dead-letter evidence exceed the budget", nafka.ErrConfig)
	}
	if err := (nafka.ConsumerReadyRequirement{MinPartitions: c.MaxAssignmentPartitions}).Validate(); err != nil {
		return runtimePlan{}, err
	}
	fetchLimit, err := (nafka.ConsumerConfig{MaxBytes: c.ConsumerMaxBytes}).PartitionFetchLimit()
	if err != nil {
		return runtimePlan{}, err
	}
	limits := TopicContractLimits{
		FullPresenceInterval:      naws.DefaultNodeTTL / 3,
		MaxRecordBytes:            maxRecordBytes,
		MaxRouteHeaderBytes:       policy.maxHeaderBytes,
		ProtocolHeaderBudgetBytes: c.ProtocolHeaderBudgetBytes,
		MaxAssignmentPartitions:   c.MaxAssignmentPartitions,
	}
	topics, err := contract.checkedTopics(limits)
	if err != nil {
		return runtimePlan{}, err
	}
	for _, topic := range topics {
		if !slices.Contains(source.Producer.Topics, topic.Name) {
			return runtimePlan{}, fmt.Errorf("%w: topic %q is absent from the Kafka source", nafka.ErrTopicContract, topic.Name)
		}
		if topic.MaxMessageBytes > min(fetchLimit, c.ConsumerMaxBytes) {
			return runtimePlan{}, fmt.Errorf("%w: topic %q exceeds the consumer receive capacity", nafka.ErrConfig, topic.Name)
		}
	}
	return runtimePlan{
		limits:    limits,
		policy:    policy,
		dataGroup: dataGroup,
	}, nil
}

// dataGroup 业务作用：固定数据面实际 group.id，确保同一节点上的默认组独立于控制组。
// 参数说明：
// - source：提供广播实例身份的真实 Kafka 来源配置。
// - topic：实际数据主题，用于隔离不同的业务数据流。
// 返回：已显式声明的完整组名或按主题、节点与实例派生的组名。身份非法时返回错误。
func (c RuntimeConfig) dataGroup(source nafka.SourceConfig, topic string) (string, error) {
	if c.DataGroup != "" {
		if !validHeaderValue(c.DataGroup) {
			return "", nafka.ErrConfig
		}
		return source.ResolvedConsumerGroup(nafka.ConsumerConfig{Group: c.DataGroup})
	}
	return source.ResolvedConsumerGroup(nafka.ConsumerConfig{
		Broadcast: &nafka.ConsumerBroadcastConfig{Scope: "naws-data:" + topic + ":" + c.LocalNode},
	})
}

// deadLetterEvidence 业务作用：证明控制和数据各自有独立死信去处，并计算单组证据额度。
// 参数说明：
// - contract：包含各实际死信主题的完整契约。
// 返回：启用时为每组可持有的证据上限，关闭时为零；缺失目标、循环或容量不符时拒绝。
func (c RuntimeConfig) deadLetterEvidence(contract TopicContract) (int, error) {
	if c.DeadLetterSuffix == "" {
		if c.DeadLetterEvidenceBytes != 0 || c.Overflow == OverflowDeadLetter {
			return 0, nafka.ErrConfig
		}
		return 0, nil
	}
	for _, name := range []string{contract.Control.Name, contract.Data.Name} {
		if strings.HasSuffix(name, c.DeadLetterSuffix) || !slices.ContainsFunc(contract.DeadLetters, func(topic TopicSpec) bool {
			return topic.Name == name+c.DeadLetterSuffix
		}) {
			return 0, fmt.Errorf("%w: missing standalone dead-letter topic for %q", nafka.ErrTopicContract, name)
		}
	}
	return (nafka.DeadLetterConfig{MaxEvidenceBytes: c.DeadLetterEvidenceBytes}).EvidenceLimit(c.ConsumerMaxBytes)
}
