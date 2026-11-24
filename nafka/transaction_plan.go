package nafka

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	ErrTransactionIsolation = errors.New("Kafka transaction scope does not match the approved physical cluster")
	ErrTransactionTopology  = errors.New("Kafka transaction topic topology does not satisfy the plan")
)

// TransactionPlan 声明同一 Kafka 集群内固定的输入组、事务身份和输出范围。
type TransactionPlan struct {
	SourceID    string
	ClusterID   string
	Identity    TransactionIdentity
	Group       string
	InputTopics []string
	Outputs     []ConsumerPartition
	AckMode     ConsumerAckMode
	Limits      TransactionLimits
}

// TransactionTopicEvidence 记录事务范围内主题的实际物理代次和分区数量。
type TransactionTopicEvidence struct {
	Topic          string
	TopicID        [16]byte
	PartitionCount int32
}

// TransactionPlanEvidence 返回只读核验的完整计划、稳定事务 ID 与物理主题代次。
type TransactionPlanEvidence struct {
	Plan            TransactionPlan
	TransactionalID string
	Topics          []TransactionTopicEvidence
}

// Validate 业务作用：在取得 Kafka 组权威前检查可明确解释的事务声明。
// 参数说明: 无。
// 返回：身份、额度和全部输入输出均合法时成功，重复或不完整范围被拒绝。
func (p TransactionPlan) Validate() error {
	_, _, err := p.freeze()
	return err
}

// freeze 业务作用：核验事务计划并复制输入和输出，防止后续修改改变本轮查询范围。
// 参数说明: 无。
// 返回：按主题和分区排序的独立计划及稳定事务 ID，任一字段非法时不给出局部结果。
func (p TransactionPlan) freeze() (TransactionPlan, string, error) {
	if !validTransactionText(p.SourceID) || !validTransactionText(p.ClusterID) ||
		!validConsumerGroup(p.Group) || p.AckMode > ConsumerAckManual ||
		len(p.InputTopics) == 0 || len(p.InputTopics) > 256 || len(p.Outputs) == 0 || len(p.Outputs) > 4096 {
		return TransactionPlan{}, "", ErrTransactionConfig
	}
	if err := p.Limits.Validate(); err != nil {
		return TransactionPlan{}, "", err
	}
	id, err := p.Identity.TransactionalID()
	if err != nil {
		return TransactionPlan{}, "", err
	}
	p.InputTopics = slices.Clone(p.InputTopics)
	slices.Sort(p.InputTopics)
	for i, topic := range p.InputTopics {
		if !kafkaIdentity(topic, 249) || i > 0 && topic == p.InputTopics[i-1] {
			return TransactionPlan{}, "", ErrTransactionConfig
		}
	}
	p.Outputs = slices.Clone(p.Outputs)
	slices.SortFunc(p.Outputs, func(first, second ConsumerPartition) int {
		if offset := cmp.Compare(first.Topic, second.Topic); offset != 0 {
			return offset
		}
		return cmp.Compare(first.Partition, second.Partition)
	})
	for i, output := range p.Outputs {
		if !kafkaIdentity(output.Topic, 249) || output.Partition < 0 ||
			i > 0 && output == p.Outputs[i-1] {
			return TransactionPlan{}, "", ErrTransactionConfig
		}
	}
	return p, id, nil
}

// VerifyTransactionPlan 业务作用：通过真实 Kafka 元数据核验有界同集群事务范围。
// 参数说明：
// - ctx：所有物理身份读取共用的期限。
// - plan：明确来源、预期集群和分区的稳定事务合同。
// 返回：完整物理证据。来源不符、主题替换或分区越界时拒绝。
func (s *Source) VerifyTransactionPlan(ctx context.Context, plan TransactionPlan) (TransactionPlanEvidence, error) {
	return s.verifyTransactionPlan(ctx, plan, false)
}

// VerifyAssignedTransactionPlan 业务作用：核验等待唯一输入分区的主备事务配置。
// 参数说明：
// - ctx：所有物理身份读取共用的期限。
// - plan：必需只有一个输入主题且实际仅有 0 分区的事务合同。
// 返回：候补模式的完整物理证据。输入扩容或主题替换时拒绝。
func (s *Source) VerifyAssignedTransactionPlan(ctx context.Context, plan TransactionPlan) (TransactionPlanEvidence, error) {
	return s.verifyTransactionPlan(ctx, plan, true)
}

// VerifyTransactionPlan 业务作用：从绑定的 Kafka 来源核验同集群事务计划。
// 参数说明：
// - ctx：所有原生元数据请求共用的期限。
// - plan：业务明确声明的事务范围。
// 返回：同一来源的完整事务证据，失效句柄或物理身份不符时拒绝。
func (h *SourceHandle) VerifyTransactionPlan(ctx context.Context, plan TransactionPlan) (TransactionPlanEvidence, error) {
	if h == nil {
		return TransactionPlanEvidence{}, ErrClosed
	}
	return h.source.VerifyTransactionPlan(ctx, plan)
}

// VerifyAssignedTransactionPlan 业务作用：从绑定来源核对候补模式的唯一输入分区。
// 参数说明：
// - ctx：所有原生元数据请求共用的期限。
// - plan：业务明确声明的主备事务范围。
// 返回：同一来源的完整事务证据，来源、集群或单输入拓扑不符时拒绝。
func (h *SourceHandle) VerifyAssignedTransactionPlan(ctx context.Context, plan TransactionPlan) (TransactionPlanEvidence, error) {
	if h == nil {
		return TransactionPlanEvidence{}, ErrClosed
	}
	return h.source.VerifyAssignedTransactionPlan(ctx, plan)
}

// verifyTransactionPlan 业务作用：在来源的真实观测责任内冻结期望的全部事务拓扑。
// 参数说明：
// - ctx：本次只读验证的共同取消期限。
// - plan：来自业务的明确计划。
// - assigned：是否需要唯一输入主题和固定 0 分区的候补模式。
// 返回：保留全部物理主题代次的计划证据，错误或不完整时没有证据。
func (s *Source) verifyTransactionPlan(ctx context.Context, plan TransactionPlan, assigned bool) (TransactionPlanEvidence, error) {
	if s == nil || s.state == nil {
		return TransactionPlanEvidence{}, ErrClosed
	}
	plan, id, err := plan.freeze()
	if err != nil {
		return TransactionPlanEvidence{}, err
	}
	if plan.SourceID != s.state.name || assigned && len(plan.InputTopics) != 1 {
		return TransactionPlanEvidence{}, ErrTransactionConfig
	}
	names := transactionPlanTopics(plan)
	allowed := s.state.lanes[DefaultLane].state.topics
	for _, name := range names {
		if _, ok := allowed[name]; !ok {
			// 事务范围要整体落在声明来源，不能把出站消息交给隐式补位源。
			return TransactionPlanEvidence{}, ErrTransactionConfig
		}
	}
	lease, err := s.acquireObservation(ctx, names[0], 0)
	if err != nil {
		return TransactionPlanEvidence{}, err
	}
	defer lease.release()
	ctx, cancel := context.WithTimeout(ctx, min(lease.requestTimeout, 5*time.Minute))
	defer cancel()
	topics, err := inspectTransactionTopics(ctx, lease.client, plan, names, assigned)
	if err := lease.checkOutcome(ctx, err); err != nil {
		return TransactionPlanEvidence{}, err
	}
	return TransactionPlanEvidence{
		Plan:            plan,
		TransactionalID: id,
		Topics:          topics,
	}, nil
}

// transactionPlanTopics 业务作用：得到需要一起核验物理身份的全部输入和输出主题。
// 参数说明：
// - plan：已冻结的事务计划。
// 返回：独立的去重主题表，按主题名排序。
func transactionPlanTopics(plan TransactionPlan) []string {
	names := slices.Clone(plan.InputTopics)
	for _, output := range plan.Outputs {
		names = append(names, output.Topic)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// inspectTransactionTopics 业务作用：核对全部输入输出在查询前后属于同一物理 Kafka 范围。
// 参数说明：
// - ctx：实际原生请求的共同期限。
// - client：绑定到固定来源的原生 Kafka 客户端。
// - plan：已经冻结的事务计划。
// - names：排序后的唯一输入和输出主题。
// - assigned：是否必须满足候补模式的单输入分区拓扑。
// 返回：按名称排序的完整主题代次，失权或观测到重建时无局部证据。
func inspectTransactionTopics(ctx context.Context, client *kgo.Client, plan TransactionPlan,
	names []string, assigned bool) ([]TransactionTopicEvidence, error) {
	observed := make(map[string]topicIdentity, len(names))
	for _, name := range names {
		actual, err := readTopicIdentity(ctx, client, name)
		if err != nil {
			return nil, err
		}
		if actual.cluster != plan.ClusterID {
			return nil, ErrTransactionIsolation
		}
		observed[name] = actual
	}
	if assigned && len(observed[plan.InputTopics[0]].partitions) != 1 {
		// 只有实际唯一分区 0 才能用同一稳定生产身份进行候补接管。
		return nil, ErrTransactionTopology
	}
	for _, output := range plan.Outputs {
		if output.Partition >= int32(len(observed[output.Topic].partitions)) {
			return nil, ErrTransactionTopology
		}
	}
	topics := make([]TransactionTopicEvidence, 0, len(names))
	for _, name := range names {
		before := observed[name]
		actual, err := readTopicIdentity(ctx, client, name)
		if err != nil {
			return nil, err
		}
		// 在返回完整证据前复验每个原生主题，防止同名重建或分区调整混入旧计划。
		if actual.cluster != plan.ClusterID {
			return nil, ErrTransactionIsolation
		}
		if before.topicID != actual.topicID || !slices.Equal(before.partitions, actual.partitions) {
			return nil, ErrTransactionTopology
		}
		topics = append(topics, TransactionTopicEvidence{
			Topic:          name,
			TopicID:        actual.topicID,
			PartitionCount: int32(len(actual.partitions)),
		})
	}
	return topics, nil
}
