package nafka

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	ErrAdminAuthorization = errors.New("Kafka Admin operation is not authorized")
	ErrTopicNotFound      = errors.New("Kafka broker reports that the topic does not exist")
	ErrTopicContract      = errors.New("Kafka topic differs from the declared contract")
)

// TopicSpec 声明应存在的主题、连续分区、共同副本数及指定原生配置。
type TopicSpec struct {
	Name              string
	Partitions        int32
	ReplicationFactor int32
	Configs           map[string]string
}

// TopicDescription 保存实际分区及副本事实，配置值为 nil 表示 broker 未公开。
type TopicDescription struct {
	Name              string
	Partitions        []int32
	ReplicationFactor *int32
	Configs           map[string]*string
}

// KafkaAdmin 持有所属 Kafka 来源的独立管理视图，共享来源的停机边界。
type KafkaAdmin struct {
	source   *sourceState
	readOnly bool
}

// Admin 业务作用：取得当前物理来源的受管 Kafka 管理入口。
// 参数说明: 无。
// 返回：轻量句柄。取得句柄不创建连接，已关闭的来源拒绝。
func (s *Source) Admin() (*KafkaAdmin, error) {
	if s == nil || s.state == nil || s.state.admission.Load() {
		return nil, ErrClosed
	}
	return &KafkaAdmin{source: s.state}, nil
}

// Admin 业务作用：为已明确绑定的来源提供管理能力，避免缺名时使用其它集群。
// 参数说明: 无。
// 返回：由原来源管理的独立句柄，来源不存在或已关闭时拒绝。
func (h *SourceHandle) Admin() (*KafkaAdmin, error) {
	if h == nil {
		return nil, ErrClosed
	}
	admin, err := h.source.Admin()
	if err != nil {
		return nil, err
	}
	if h.readOnlyAdmin {
		admin = admin.ReadOnly()
	}
	return admin, nil
}

// ReadOnlyAdmin 业务作用：将来源句柄允许创建的 Admin 永久收窄为只读，不改变其它业务能力。
// 参数说明: 无。
// 返回：共享原物理来源的独立句柄，不能经该句柄重新取得管理写权限。
func (h *SourceHandle) ReadOnlyAdmin() *SourceHandle {
	if h == nil {
		return nil
	}
	return &SourceHandle{
		source:        h.source,
		readOnlyAdmin: true,
	}
}

// ClusterID 业务作用：读取 broker 声明的物理集群身份，避免用节点地址推断集群。
// 参数说明：
// - ctx：查询的共同等待范围。
// 返回：broker 确认的非空集群 ID 或固定错误。
func (a *KafkaAdmin) ClusterID(ctx context.Context) (string, error) {
	return readKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client) (string, error) {
		metadata, err := requestAdminMetadata(ctx, client, []kmsg.MetadataRequestTopic{})
		if err != nil {
			return "", err
		}
		return *metadata.ClusterID, nil
	})
}

// ListTopics 业务作用：读取当前 broker 可见且没有资源级错误的主题集合。
// 参数说明：
// - ctx：本轮元数据查询范围。
// 返回：排序后的独立主题名称列表，整体查询或无效响应时返回错误。
func (a *KafkaAdmin) ListTopics(ctx context.Context) ([]string, error) {
	return readKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client) ([]string, error) {
		metadata, err := requestAdminMetadata(ctx, client, nil)
		if err != nil {
			return nil, err
		}
		names := make([]string, 0, len(metadata.Topics))
		for _, item := range metadata.Topics {
			if item.ErrorCode != 0 {
				continue
			}
			if item.Topic == nil || !kafkaIdentity(*item.Topic, 249) {
				return nil, ErrObservation
			}
			names = append(names, *item.Topic)
		}
		slices.Sort(names)
		if len(slices.Compact(names)) != len(names) {
			return nil, ErrObservation
		}
		return names, nil
	})
}

// TopicExists 业务作用：独立核实单个主题是否存在，不从列表缺席或其它故障推断不存在。
// 参数说明：
// - ctx：本次实际查询等待范围。
// - topic：要查询的确切主题名称。
// 返回：broker 确认存在为 true，明确返回 UnknownTopicOrPartition 为 false，其余情况返回错误。
func (a *KafkaAdmin) TopicExists(ctx context.Context, topic string) (bool, error) {
	if !kafkaIdentity(topic, 249) {
		return false, ErrConfig
	}
	return readKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client) (bool, error) {
		_, _, err := readAdminTopic(ctx, client, topic)
		if errors.Is(err, ErrTopicNotFound) {
			return false, nil
		}
		return err == nil, err
	})
}

// PartitionsFor 业务作用：查读目标主题的实际分区列表，避免为只需元数据的请求要求读配置权限。
// 参数说明：
// - ctx：本次查询范围。
// - topic：确切主题名称。
// 返回：升序独立分区号，资源不存在、没有权限或观测失败时返回错误。
func (a *KafkaAdmin) PartitionsFor(ctx context.Context, topic string) ([]int32, error) {
	description, err := a.DescribeTopic(ctx, topic, false)
	return description.Partitions, err
}

// DescribeTopic 业务作用：读取实际分区、副本及可选主题配置，以支持启动核验和诊断。
// 参数说明：
// - ctx：元数据及配置的共用范围。
// - topic：确切主题名称。
// - includeConfigs：是否额外申请并读出原生主题配置。
// 返回：完整实际描述。不同分区副本数不一致时 ReplicationFactor 为空，元数据不全或实际查询失败时返回错误。
func (a *KafkaAdmin) DescribeTopic(ctx context.Context, topic string, includeConfigs bool) (TopicDescription, error) {
	if !kafkaIdentity(topic, 249) {
		return TopicDescription{}, ErrConfig
	}
	return readKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client) (TopicDescription, error) {
		return describeAdminTopic(ctx, client, topic, includeConfigs)
	})
}

// VerifyTopic 业务作用：核实实际主题是否满足应用要求的分区、副本及配置，不创建或更改资源。
// 参数说明：
// - ctx：全部只读核验共用的截止范围。
// - spec：期望的主题规格及配置子集。
// 返回：确定匹配时交付实际描述，明确漂移返回 ErrTopicContract，观测失败或缺少权限保留实际分类。
func (a *KafkaAdmin) VerifyTopic(ctx context.Context, spec TopicSpec) (TopicDescription, error) {
	if err := validateTopicSpec(spec); err != nil {
		return TopicDescription{}, err
	}
	expected := maps.Clone(spec.Configs)
	return readKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client) (TopicDescription, error) {
		actual, err := describeAdminTopic(ctx, client, spec.Name, len(expected) > 0)
		if err != nil {
			return TopicDescription{}, err
		}
		// 缺少可用副本或配置证据不能视为匹配，也不能代替调用方发出管理写入。
		if len(actual.Partitions) != int(spec.Partitions) || actual.ReplicationFactor == nil || *actual.ReplicationFactor != spec.ReplicationFactor {
			return TopicDescription{}, ErrTopicContract
		}
		for index, partition := range actual.Partitions {
			if partition != int32(index) {
				return TopicDescription{}, ErrTopicContract
			}
		}
		for key, value := range expected {
			if observed := actual.Configs[key]; observed == nil || *observed != value {
				return TopicDescription{}, ErrTopicContract
			}
		}
		return actual, nil
	})
}

// validateTopicSpec 业务作用：在取得管理连接前核对业务主题的结构及原生配置文本。
// 参数说明：
// - spec：候选主题合同。
// 返回：名称、正分区及副本数均有效且配置文本可以交付时成功。
func validateTopicSpec(spec TopicSpec) error {
	if !kafkaIdentity(spec.Name, 249) || spec.Partitions <= 0 || spec.ReplicationFactor <= 0 || spec.ReplicationFactor > math.MaxInt16 {
		return ErrConfig
	}
	for key, value := range spec.Configs {
		if !validAdminTopicConfig(key, value) {
			return ErrConfig
		}
	}
	return nil
}

// validAdminTopicConfig 业务作用：统一约束创建及增量更新接受的 Kafka 主题配置文本。
// 参数说明：
// - key：确切配置名。
// - value：将交给 broker 的文本，恢复默认值时允许为空。
// 返回：非空键和可用 UTF-8 文本为真，具体键值语义由 broker 裁决。
func validAdminTopicConfig(key, value string) bool {
	return strings.TrimSpace(key) != "" && !strings.ContainsRune(key, '\x00') && !strings.ContainsRune(value, '\x00') &&
		utf8.ValidString(key) && utf8.ValidString(value)
}

// readKafkaAdmin 业务作用：将管理只读操作完整绑定到原连接、来源停止门禁及同一网络预算。
// 参数说明：
// - ctx：调用方接受的等待范围。
// - admin：已绑定的原 Kafka 来源管理视图。
// - query：单次实际读取及其结果核验。
// 返回：只有来源仍开放且本次查询完整有效时交付结果，超额、失败或关闭时不返回部分证据。
func readKafkaAdmin[T any](ctx context.Context, admin *KafkaAdmin, query func(context.Context, *kgo.Client) (T, error)) (T, error) {
	var zero T
	if admin == nil || admin.source == nil {
		return zero, ErrClosed
	}
	if ctx == nil {
		return zero, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	source := admin.source
	lease, err := source.admin.acquire(source, "admin", false)
	if err != nil {
		return zero, err
	}
	defer lease.release()
	ctx, cancel := context.WithTimeout(ctx, min(lease.requestTimeout, 5*time.Minute))
	defer cancel()
	result, err := query(ctx, lease.client)
	if err := lease.checkOutcome(ctx, err); err != nil {
		return zero, err
	}
	return result, nil
}

// requestAdminMetadata 业务作用：以明确只读的客户端请求抓取真实 Kafka 元数据。
// 参数说明：
// - ctx：当前共享的管理操作范围。
// - client：原物理来源的管理连接。
// - topics：nil 请求可见主题列表，空列表仅请求集群，非空列表请求明确主题。
// 返回：包含真实集群身份的响应，传输失败或身份不全时拒绝。
func requestAdminMetadata(ctx context.Context, client *kgo.Client, topics []kmsg.MetadataRequestTopic) (*kmsg.MetadataResponse, error) {
	request := kmsg.NewPtrMetadataRequest()
	// 存在性和契约读取不能改变真实资源，关闭协议默认的同名主题自动创建能力。
	request.AllowAutoTopicCreation = false
	request.Topics = topics
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, kafkaAdminError(err)
	}
	if response == nil || response.ClusterID == nil || len(*response.ClusterID) == 0 ||
		len(*response.ClusterID) > 1024 || !utf8.ValidString(*response.ClusterID) {
		return nil, ErrObservation
	}
	return response, nil
}

// readAdminTopic 业务作用：取得明确匹配的 broker 主题资源和所属集群证据。
// 参数说明：
// - ctx：本次管理查询范围。
// - client：当前实际来源的管理连接。
// - topic：请求的唯一主题名称。
// 返回：集群及主题资源级响应。资源缺席、响应错位或拒绝分别交付固定失败。
func readAdminTopic(ctx context.Context, client *kgo.Client, topic string) (string, kmsg.MetadataResponseTopic, error) {
	metadata, err := requestAdminMetadata(ctx, client, []kmsg.MetadataRequestTopic{{Topic: &topic}})
	if err != nil {
		return "", kmsg.MetadataResponseTopic{}, err
	}
	if len(metadata.Topics) != 1 || metadata.Topics[0].Topic == nil || *metadata.Topics[0].Topic != topic {
		return "", kmsg.MetadataResponseTopic{}, ErrObservation
	}
	item := metadata.Topics[0]
	if item.ErrorCode != 0 {
		return "", kmsg.MetadataResponseTopic{}, kafkaAdminError(kerr.ErrorForCode(item.ErrorCode))
	}
	return *metadata.ClusterID, item, nil
}

// kafkaAdminError 业务作用：把真实 broker 的确切缺席与权限错误从一般观测失败中分开。
// 参数说明：
// - err：Kafka 管理请求或目标资源携带的实际错误。
// 返回：固定失败类型，未知或无效响应不能被视为不存在。
func kafkaAdminError(err error) error {
	switch {
	case errors.Is(err, kerr.UnknownTopicOrPartition):
		return ErrTopicNotFound
	case errors.Is(err, kerr.TopicAuthorizationFailed), errors.Is(err, kerr.GroupAuthorizationFailed), errors.Is(err, kerr.ClusterAuthorizationFailed):
		return ErrAdminAuthorization
	default:
		return ErrObservation
	}
}
