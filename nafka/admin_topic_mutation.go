package nafka

import (
	"context"
	"maps"
	"slices"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// DeleteTopic 业务作用：向实际 broker 提交指定主题的删除，保留确切拒绝与结果未知的区别。
// 参数说明：
// - ctx：准入及本次等待范围。
// - topic：要删除的确切主题名称。
// 返回：仅在该主题获 broker 确认时成功。删除可能不可逆，结果未知时需要回读。
func (a *KafkaAdmin) DeleteTopic(ctx context.Context, topic string) error {
	if err := a.ensureAdminWrite(); err != nil {
		return err
	}
	if !kafkaIdentity(topic, 249) {
		return ErrConfig
	}
	_, err := mutateKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client, timeout int32) (struct{}, error) {
		request := kmsg.NewPtrDeleteTopicsRequest()
		request.TopicNames = []string{topic}
		request.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &topic}}
		request.TimeoutMillis = timeout
		// 只提交单个明确命名的资源，以其独立确认裁决删除，绝不从请求级成功推定结果。
		response, err := request.RequestWith(ctx, client)
		if err != nil {
			return struct{}{}, adminMutationError(err)
		}
		if response == nil || len(response.Topics) != 1 || response.Topics[0].Topic == nil || *response.Topics[0].Topic != topic {
			return struct{}{}, ErrAdminOutcomeUnknown
		}
		return struct{}{}, adminMutationCode(response.Topics[0].ErrorCode)
	})
	return err
}

// IncreasePartitions 业务作用：以 broker 单次操作把确切主题扩至指定分区总数。
// 参数说明：
// - ctx：准入及本次等待范围。
// - topic：目标主题名称。
// - totalPartitions：正数形式的分区目标总数。
// 返回：实际目标资源确认时成功，非递增数量由 broker 拒绝，结果未知时应查询当前分区数。
func (a *KafkaAdmin) IncreasePartitions(ctx context.Context, topic string, totalPartitions int32) error {
	if err := a.ensureAdminWrite(); err != nil {
		return err
	}
	if !kafkaIdentity(topic, 249) || totalPartitions <= 0 {
		return ErrConfig
	}
	_, err := mutateKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client, timeout int32) (struct{}, error) {
		request := kmsg.NewPtrCreatePartitionsRequest()
		request.TimeoutMillis = timeout
		request.Topics = []kmsg.CreatePartitionsRequestTopic{{
			Topic: topic,
			Count: totalPartitions,
		}}
		// 让 controller 对当前资源裁决是否递增，避免以可能过期的本地分区数授权修改。
		response, err := request.RequestWith(ctx, client)
		if err != nil {
			return struct{}{}, adminMutationError(err)
		}
		if response == nil || len(response.Topics) != 1 || response.Topics[0].Topic != topic {
			return struct{}{}, ErrAdminOutcomeUnknown
		}
		return struct{}{}, adminMutationCode(response.Topics[0].ErrorCode)
	})
	return err
}

// AlterTopicConfig 业务作用：以增量协议修改主题的单个配置项，保留其它配置项。
// 参数说明：
// - ctx：准入及本次等待范围。
// - topic：目标主题名称。
// - key：指定配置键。
// - value：要设置的文本。
// 返回：broker 明确确认时成功，不支持增量协议时拒绝，未确认时保留结果未知。
func (a *KafkaAdmin) AlterTopicConfig(ctx context.Context, topic, key, value string) error {
	return a.AlterTopicConfigs(ctx, topic, map[string]*string{key: &value})
}

// AlterTopicConfigs 业务作用：以一次增量原生请求提交指定键，未声明的配置由 broker 原样保留。
// 参数说明：
// - ctx：本次准入及等待范围。
// - topic：目标主题名称。
// - changes：非 nil 值设置该键，nil 恢复 broker 默认值。
// 返回：收到唯一目标资源确认时成功。协议不支持时拒绝，避免整组配置覆盖。
func (a *KafkaAdmin) AlterTopicConfigs(ctx context.Context, topic string, changes map[string]*string) error {
	if err := a.ensureAdminWrite(); err != nil {
		return err
	}
	if !kafkaIdentity(topic, 249) || len(changes) == 0 {
		return ErrConfig
	}
	resource := kmsg.IncrementalAlterConfigsRequestResource{
		ResourceType: kmsg.ConfigResourceTypeTopic,
		ResourceName: topic,
		Configs:      make([]kmsg.IncrementalAlterConfigsRequestResourceConfig, 0, len(changes)),
	}
	for _, name := range slices.Sorted(maps.Keys(changes)) {
		change := kmsg.IncrementalAlterConfigsRequestResourceConfig{
			Name: name,
			Op:   kmsg.IncrementalAlterConfigOpDelete,
		}
		var text string
		if value := changes[name]; value != nil {
			text = *value
			change.Op = kmsg.IncrementalAlterConfigOpSet
			change.Value = &text
		}
		if !validAdminTopicConfig(name, text) {
			return ErrConfig
		}
		resource.Configs = append(resource.Configs, change)
	}
	_, err := mutateKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client, _ int32) (struct{}, error) {
		broker, err := adminIncrementalBroker(ctx, client)
		if err != nil {
			return struct{}{}, err
		}
		request := kmsg.NewPtrIncrementalAlterConfigsRequest()
		request.Resources = []kmsg.IncrementalAlterConfigsRequestResource{resource}
		// 向已确认支持增量配置的同一 broker 提交一次，不能退回整组覆盖或由其他 broker 再发。
		reply, err := broker.Request(ctx, request)
		if err != nil {
			return struct{}{}, adminMutationError(err)
		}
		response, ok := reply.(*kmsg.IncrementalAlterConfigsResponse)
		if !ok || response == nil || len(response.Resources) != 1 {
			return struct{}{}, ErrAdminOutcomeUnknown
		}
		confirmed := response.Resources[0]
		if confirmed.ResourceType != resource.ResourceType || confirmed.ResourceName != topic {
			return struct{}{}, ErrAdminOutcomeUnknown
		}
		return struct{}{}, adminMutationCode(confirmed.ErrorCode)
	})
	return err
}

// adminIncrementalBroker 业务作用：在任何配置副作用前确认用于实际发送的 broker 支持增量协议。
// 参数说明：
// - ctx：同一次管理调用剩余的真实期限。
// - client：原来源管理连接。
// 返回：原 broker 句柄或固定能力及观测错误，未确认增量能力时不得发送配置。
func adminIncrementalBroker(ctx context.Context, client *kgo.Client) (*kgo.Broker, error) {
	metadata, err := requestAdminMetadata(ctx, client, []kmsg.MetadataRequestTopic{})
	if err != nil {
		return nil, err
	}
	if len(metadata.Brokers) == 0 || metadata.Brokers[0].NodeID < 0 {
		return nil, ErrObservation
	}
	broker := client.Broker(int(metadata.Brokers[0].NodeID))
	request := kmsg.NewPtrApiVersionsRequest()
	request.ClientSoftwareName = "nasa-runtime-go"
	request.ClientSoftwareVersion = "go"
	reply, err := broker.Request(ctx, request)
	if err != nil {
		return nil, kafkaAdminError(err)
	}
	response, ok := reply.(*kmsg.ApiVersionsResponse)
	if !ok || response == nil || response.ErrorCode != 0 {
		return nil, ErrObservation
	}
	for _, capability := range response.ApiKeys {
		if capability.ApiKey == int16(kmsg.IncrementalAlterConfigs) {
			if capability.MinVersion < 0 || capability.MaxVersion < capability.MinVersion {
				return nil, ErrObservation
			}
			if capability.MinVersion <= (&kmsg.IncrementalAlterConfigsRequest{}).MaxVersion() {
				return broker, nil
			}
			break
		}
	}
	return nil, ErrAdminUnsupported
}

// adminMutationCode 业务作用：以唯一目标资源的原生状态证明管理结果。
// 参数说明：
// - code：已核对目标身份的 Kafka 资源错误码。
// 返回：成功确认到达时返回 nil，其余交由统一管理错误分类。
func adminMutationCode(code int16) error {
	if code == 0 {
		return nil
	}
	return adminMutationError(kerr.ErrorForCode(code))
}
