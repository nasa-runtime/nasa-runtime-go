package kafka

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"nasa/nafka"
)

// TopicManagement 决定启动检查是否具有创建缺失主题的权限。
type TopicManagement uint8

const (
	ValidateOnly TopicManagement = iota
	CreateIfAbsent
)

// TopicSpec 描述一个集群控制、数据或死信主题所需的原生属性。
type TopicSpec struct {
	Name              string
	Partitions        int32
	ReplicationFactor int32
	MinInSyncReplicas int32
	CleanupPolicy     string
	RetentionMillis   int64
	MaxMessageBytes   int
}

// TopicContract 保存各主题的独立身份及启动时要验证的拓扑与配置。
type TopicContract struct {
	Management            TopicManagement
	Control               TopicSpec
	Data                  TopicSpec
	DeadLetters           []TopicSpec
	StrictDescribeConfigs bool
}

// TopicContractLimits 提供主题容量应覆盖的应用记录上限和完整 presence 的最短保留依据。
type TopicContractLimits struct {
	FullPresenceInterval      time.Duration
	MaxRecordBytes            int
	MaxRouteHeaderBytes       int
	ProtocolHeaderBudgetBytes int
	MaxAssignmentPartitions   int
}

// Validate 业务作用：在取得 broker 管理能力之前核对完整主题声明。
// 参数说明：
// - limits：应用冻结的容量、完整 presence 间隔及可接管分区数。
// 返回：本地约束满足时成功，配置不完整、身份重复或容量和持久性不足时返回契约错误。
func (c TopicContract) Validate(limits TopicContractLimits) error {
	_, err := c.checkedTopics(limits)
	return err
}

// checkedTopics 业务作用：在任何可能的管理写入前冻结全部互相约束的主题。
// 参数说明：
// - limits：记录、头部、分区数及控制周期的上层保护条件。
// 返回：按控制、数据、死信排列的独立声明。无效时没有可交给管理端的部分列表。
func (c TopicContract) checkedTopics(limits TopicContractLimits) ([]TopicSpec, error) {
	if c.Management > CreateIfAbsent || c.Management == ValidateOnly && !c.StrictDescribeConfigs {
		return nil, fmt.Errorf("%w (configuration verification is required in read-only mode)", nafka.ErrTopicContract)
	}
	if limits.FullPresenceInterval < time.Millisecond || limits.FullPresenceInterval%time.Millisecond != 0 ||
		limits.MaxRecordBytes <= 0 || limits.MaxRouteHeaderBytes <= 0 ||
		limits.ProtocolHeaderBudgetBytes <= 0 || limits.MaxAssignmentPartitions <= 0 {
		return nil, fmt.Errorf("%w (invalid application limits)", nafka.ErrTopicContract)
	}
	if limits.MaxRecordBytes > math.MaxInt-limits.MaxRouteHeaderBytes ||
		limits.MaxRecordBytes+limits.MaxRouteHeaderBytes > math.MaxInt-limits.ProtocolHeaderBudgetBytes {
		return nil, fmt.Errorf("%w (combined message capacity exceeds its representation)", nafka.ErrTopicContract)
	}
	requiredBytes := limits.MaxRecordBytes + limits.MaxRouteHeaderBytes + limits.ProtocolHeaderBudgetBytes
	topics := make([]TopicSpec, 0, 2+len(c.DeadLetters))
	topics = append(topics, c.Control, c.Data)
	topics = append(topics, c.DeadLetters...)
	names := make(map[string]struct{}, len(topics))
	for _, topic := range topics {
		if _, exists := names[topic.Name]; exists {
			return nil, fmt.Errorf("%w (topic %q is shared by more than one role)", nafka.ErrTopicContract, topic.Name)
		}
		names[topic.Name] = struct{}{}
		if int(topic.Partitions) > limits.MaxAssignmentPartitions || topic.MinInSyncReplicas <= 0 ||
			topic.MinInSyncReplicas > topic.ReplicationFactor || topic.CleanupPolicy != "delete" ||
			topic.RetentionMillis <= 0 || topic.MaxMessageBytes < requiredBytes || topic.MaxMessageBytes > math.MaxInt32 ||
			topic.nativeTopicSpec(true).Validate() != nil {
			return nil, fmt.Errorf("%w (topic %q has invalid topology or capacity)", nafka.ErrTopicContract, topic.Name)
		}
		// 只读部署只能依赖已经配置的冗余，单副本开发主题不能被当作可接管的生产来源。
		if c.Management == ValidateOnly && (topic.ReplicationFactor < 3 || topic.MinInSyncReplicas < 2) {
			return nil, fmt.Errorf("%w (topic %q has insufficient replication)", nafka.ErrTopicContract, topic.Name)
		}
	}
	// 控制流保留至少三个完整 presence 周期，以便单个快照缺失后仍可恢复节点目录。
	if c.Control.RetentionMillis < 3*limits.FullPresenceInterval.Milliseconds() {
		return nil, fmt.Errorf("%w (control topic retention is below three presence intervals)", nafka.ErrTopicContract)
	}
	return topics, nil
}

// nativeTopicSpec 业务作用：将 socket 主题条件转换为通用 Kafka 管理请求。
// 参数说明：
// - create：是否需要把可比较下限的消息容量也写入创建配置。
// 返回：可供创建或核对的原生规格。消息容量在只读核对中按数值下限独立判断。
func (t TopicSpec) nativeTopicSpec(create bool) nafka.TopicSpec {
	configs := map[string]string{
		"cleanup.policy":      t.CleanupPolicy,
		"retention.ms":        strconv.FormatInt(t.RetentionMillis, 10),
		"min.insync.replicas": strconv.FormatInt(int64(t.MinInSyncReplicas), 10),
	}
	if create {
		configs["max.message.bytes"] = strconv.Itoa(t.MaxMessageBytes)
	}
	return nafka.TopicSpec{
		Name:              t.Name,
		Partitions:        t.Partitions,
		ReplicationFactor: t.ReplicationFactor,
		Configs:           configs,
	}
}

// Enforce 业务作用：在启动消费之前证明全部主题匹配契约，并在显式允许时创建缺失主题。
// 参数说明：
// - ctx：所有创建、读取和等待共享的期限。
// - admin：绑定同一物理 Kafka 来源的管理视图。
// - limits：应用安全上限与 presence 策略。
// 返回：实际主题全部可用时成功。只读路径没有写入，部分创建已生效时保留原结果。
func (c TopicContract) Enforce(ctx context.Context, admin *nafka.KafkaAdmin, limits TopicContractLimits) error {
	if ctx == nil || admin == nil {
		return nafka.ErrConfig
	}
	topics, err := c.checkedTopics(limits)
	if err != nil {
		return err
	}
	created := make(map[string]bool)
	if c.Management == CreateIfAbsent {
		for _, topic := range topics {
			exists, err := admin.TopicExists(ctx, topic.Name)
			if err != nil {
				return err
			}
			if exists {
				continue
			}
			// 只有实际读取为缺失且显式授予创建权限时才改变 broker，原有主题全部进入只读复核。
			result, err := admin.CreateTopicIfAbsent(ctx, topic.nativeTopicSpec(true))
			if err != nil {
				return err
			}
			created[topic.Name] = result == nafka.TopicCreated || result == nafka.TopicAlreadyExists
		}
	}
	return c.verifyTopics(ctx, admin.ReadOnly(), topics, created)
}

// Audit 业务作用：在已运行的控制与数据面独立复核真实主题，供宿主处置确定漂移。
// 参数说明：
// - ctx：本轮只读证据的共用期限。
// - admin：当前使用的原 Kafka 来源管理视图。
// - limits：启动时冻结的应用容量及保留条件。
// 返回：全量读取匹配时成功，确定漂移保留契约错误，权限与传输失败保留实际分类。
func (c TopicContract) Audit(ctx context.Context, admin *nafka.KafkaAdmin, limits TopicContractLimits) error {
	if ctx == nil || admin == nil {
		return nafka.ErrConfig
	}
	topics, err := c.checkedTopics(limits)
	if err != nil {
		return err
	}
	return c.verifyTopics(ctx, admin.ReadOnly(), topics, nil)
}

// verifyTopics 业务作用：按同一管理来源读取所有主题，按稳定顺序报告首个不一致或观测失败。
// 参数说明：
// - ctx：完整核对共享的取消范围。
// - admin：允许读取现有主题及配置的原管理视图。
// - topics：已冻结且通过全局核对的主题声明。
// - created：刚收到创建或并发创建响应的主题，允许等待元数据可见。
// 返回：全部实际拓扑和所需配置符合契约时成功，任何肯定缺失、漂移或无法读取均拒绝准入。
func (c TopicContract) verifyTopics(ctx context.Context, admin *nafka.KafkaAdmin, topics []TopicSpec, created map[string]bool) error {
	for _, topic := range topics {
		spec := topic.nativeTopicSpec(false)
		if !c.StrictDescribeConfigs {
			spec.Configs = nil
		}
		for attempt := 1; ; attempt++ {
			actual, err := admin.VerifyTopic(ctx, spec)
			propagating := errors.Is(err, nafka.ErrTopicNotFound) || errors.Is(err, nafka.ErrTopologyChanged)
			if created[topic.Name] && propagating && attempt < 100 {
				// 新主题可能尚未在各 broker 上形成同一拓扑。只等待收敛，确定配置漂移仍立即拒绝。
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(50 * time.Millisecond):
				}
				continue
			}
			if errors.Is(err, nafka.ErrTopicNotFound) {
				return fmt.Errorf("%w (topic %q was not found)", errors.Join(nafka.ErrTopicContract, err), topic.Name)
			}
			if err != nil {
				return fmt.Errorf("Kafka socket topic %q (%w)", topic.Name, err)
			}
			if c.StrictDescribeConfigs {
				raw := actual.Configs["max.message.bytes"]
				if raw == nil {
					return fmt.Errorf("%w (topic %q has no message capacity evidence)", nafka.ErrTopicContract, topic.Name)
				}
				capacity, err := strconv.ParseInt(*raw, 10, 32)
				if err != nil || capacity < int64(topic.MaxMessageBytes) {
					return fmt.Errorf("%w (topic %q has insufficient message capacity)", nafka.ErrTopicContract, topic.Name)
				}
			}
			break
		}
	}
	return nil
}
