package nafka

import (
	"cmp"

	"github.com/twmb/franz-go/pkg/kgo"
)

// compareKafkaPartition 业务作用：使冻结范围及组位点使用同一个 Kafka 分区顺序。
// 参数说明：
// - first：需要排序的输入或输出分区。
// - second：参与比较的分区。
// 返回：先按主题名、再按实际分区号排序的比较结果。
func compareKafkaPartition(first, second ConsumerPartition) int {
	if diff := cmp.Compare(first.Topic, second.Topic); diff != 0 {
		return diff
	}
	return cmp.Compare(first.Partition, second.Partition)
}

type kafkaPartitioner struct {
	fallback kgo.Partitioner
}

type topicPartitioner struct {
	kgo.TopicPartitioner
}

// ForTopic 业务作用：让显式分区和 Kafka 的 key 分区规则共享同一主题的元数据。
// 参数说明：
// - topic：Kafka 实际主题。
// 返回：该主题独立使用的分区器。
func (p kafkaPartitioner) ForTopic(topic string) kgo.TopicPartitioner {
	return topicPartitioner{TopicPartitioner: p.fallback.ForTopic(topic)}
}

// RequiresConsistency 业务作用：在目标分区不可写时保留显式分区或固定 key 的最终目的地。
// 参数说明：
// - record：已经接管的 Kafka 记录。
// 返回：固定目标或根据 key 需要固定分区时为 true。
func (p topicPartitioner) RequiresConsistency(record *kgo.Record) bool {
	return record.Partition >= 0 || p.TopicPartitioner.RequiresConsistency(record)
}

// Partition 业务作用：优先使用业务声明的分区，否则保持 Kafka murmur2 key 路由与无 key 的选择规则。
// 参数说明：
// - record：已经接管的 Kafka 记录。
// - total：本次元数据中的候选分区数。
// 返回：选定的分区索引；越界的显式索引由客户端拒绝，避免写到其他分区。
func (p topicPartitioner) Partition(record *kgo.Record, total int) int {
	if record.Partition >= 0 {
		return int(record.Partition)
	}
	return p.TopicPartitioner.Partition(record, total)
}

// OnNewBatch 业务作用：保留无 key 消息在同一 Kafka 批中的分区选择能力。
// 参数说明: 无。
// 返回：无返回值。只有底层支持批变更通知时才推进其批次状态。
func (p topicPartitioner) OnNewBatch() {
	if partitioner, ok := p.TopicPartitioner.(kgo.TopicPartitionerOnNewBatch); ok {
		partitioner.OnNewBatch()
	}
}
