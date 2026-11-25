package nafka

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// describeAdminTopic 业务作用：在同一预算内组合实际分区、共同副本数和可选配置，并复验配置所对应的主题代次。
// 参数说明：
// - ctx：全部网络往返的共同等待范围。
// - client：已锁定来源的管理连接。
// - topic：查询的确切主题。
// - includeConfigs：是否需要额外获取主题配置。
// 返回：完整独立描述。未启用配置查询时不取得 DescribeConfigs 权限，任一请求失败不交付局部证据。
func describeAdminTopic(ctx context.Context, client *kgo.Client, topic string, includeConfigs bool) (TopicDescription, error) {
	cluster, metadata, err := readAdminTopic(ctx, client, topic)
	if err != nil {
		return TopicDescription{}, err
	}
	if len(metadata.Partitions) == 0 {
		return TopicDescription{}, ErrObservation
	}
	slices.SortFunc(metadata.Partitions, compareAdminPartition)
	description := TopicDescription{
		Name:       topic,
		Partitions: make([]int32, len(metadata.Partitions)),
	}
	factor := int32(len(metadata.Partitions[0].Replicas))
	for index, partition := range metadata.Partitions {
		if partition.ErrorCode != 0 {
			return TopicDescription{}, kafkaAdminError(kerr.ErrorForCode(partition.ErrorCode))
		}
		if partition.Partition < 0 || len(partition.Replicas) == 0 || index > 0 && metadata.Partitions[index-1].Partition == partition.Partition {
			return TopicDescription{}, ErrObservation
		}
		description.Partitions[index] = partition.Partition
		if len(partition.Replicas) != int(factor) {
			factor = 0
		}
	}
	if factor != 0 {
		description.ReplicationFactor = &factor
	}
	if !includeConfigs {
		return description, nil
	}
	description.Configs, err = readAdminTopicConfigs(ctx, client, topic)
	if err != nil {
		return TopicDescription{}, err
	}
	// DescribeConfigs 按名字寻址。复验物理身份和副本分配，避免把同名重建或重分配后的事实合到旧拓扑。
	afterCluster, after, err := readAdminTopic(ctx, client, topic)
	if errors.Is(err, ErrTopicNotFound) {
		return TopicDescription{}, ErrTopologyChanged
	}
	if err != nil {
		return TopicDescription{}, err
	}
	slices.SortFunc(after.Partitions, compareAdminPartition)
	if cluster != afterCluster || metadata.TopicID != after.TopicID || !slices.EqualFunc(metadata.Partitions, after.Partitions, sameAdminPartition) {
		return TopicDescription{}, ErrTopologyChanged
	}
	return description, nil
}

// compareAdminPartition 业务作用：把 broker 分区按稳定编号排序，响应排列变化不改变合同。
// 参数说明：
// - left：第一份分区元数据。
// - right：第二份分区元数据。
// 返回：物理分区编号的比较结果。
func compareAdminPartition(left, right kmsg.MetadataResponseTopicPartition) int {
	return cmp.Compare(left.Partition, right.Partition)
}

// sameAdminPartition 业务作用：复验配置读取期间分区和副本分配是否保持相同，leader 选举不改变副本合同。
// 参数说明：
// - before：配置读取前的分区元数据。
// - after：配置读取后的分区元数据。
// 返回：分区号、可观测性和副本分配全相同为真。
func sameAdminPartition(before, after kmsg.MetadataResponseTopicPartition) bool {
	return before.Partition == after.Partition && before.ErrorCode == after.ErrorCode && slices.Equal(before.Replicas, after.Replicas)
}

// readAdminTopicConfigs 业务作用：按精确资源读取主题配置，确保 broker 标记的敏感内容始终保持隐藏。
// 参数说明：
// - ctx：本轮操作的剩余等待范围。
// - client：明确源的管理连接。
// - topic：已找到的原生主题名。
// 返回：只含唯一配置名的独立映射，未公开或敏感值为 nil，错误、缺席或错位响应拒绝。
func readAdminTopicConfigs(ctx context.Context, client *kgo.Client, topic string) (map[string]*string, error) {
	request := kmsg.NewPtrDescribeConfigsRequest()
	request.Resources = []kmsg.DescribeConfigsRequestResource{{
		ResourceType: kmsg.ConfigResourceTypeTopic,
		ResourceName: topic,
	}}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, kafkaAdminError(err)
	}
	if response == nil || len(response.Resources) != 1 {
		return nil, ErrObservation
	}
	resource := response.Resources[0]
	if resource.ResourceType != kmsg.ConfigResourceTypeTopic || resource.ResourceName != topic {
		return nil, ErrObservation
	}
	if resource.ErrorCode != 0 {
		return nil, kafkaAdminError(kerr.ErrorForCode(resource.ErrorCode))
	}
	values := make(map[string]*string, len(resource.Configs))
	for _, config := range resource.Configs {
		if _, duplicate := values[config.Name]; duplicate || config.Name == "" || !utf8.ValidString(config.Name) {
			return nil, ErrObservation
		}
		values[config.Name] = nil
		if config.Value != nil && !config.IsSensitive {
			value := *config.Value
			values[config.Name] = &value
		}
	}
	return values, nil
}
