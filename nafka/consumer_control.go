package nafka

import (
	"context"
	"errors"
	"slices"
	"time"
)

var ErrConsumerGroupMissing = errors.New("Kafka consumer group has no owner in the source")

// ConsumerControlOperation 是原分区上的明确控制方式。
type ConsumerControlOperation uint8

const (
	ConsumerControlPause ConsumerControlOperation = iota + 1
	ConsumerControlResume
	ConsumerControlSeek
	ConsumerControlBeginning
	ConsumerControlEnd
	ConsumerControlTimestamp
	ConsumerControlCommitted
)

// ConsumerPartitionControl 描述一个分区的操作。Value 用于绝对位点或 Unix 毫秒，其它操作要求零值。
type ConsumerPartitionControl struct {
	Operation ConsumerControlOperation
	Value     int64
}

// ConsumerControlOutcome 保存生成报告时单个分区操作所持有的证据。
type ConsumerControlOutcome string

const (
	ConsumerControlApplied    ConsumerControlOutcome = "applied"
	ConsumerControlNotApplied ConsumerControlOutcome = "not_applied"
	// ConsumerControlUnknown 表示副作用可能已经发生，现有证据无法确认结果。
	ConsumerControlUnknown      ConsumerControlOutcome = "unknown"
	ConsumerControlOwnerChanged ConsumerControlOutcome = "owner_changed"
)

// ConsumerControlReport 保存一次混合控制的原来源、组和各目标结果。
type ConsumerControlReport struct {
	Source   string
	Group    string
	Outcomes map[ConsumerPartition]ConsumerControlOutcome
}

type consumerControlOwner struct {
	assignment uint64
	member     groupGeneration
}

type consumerControlTarget struct {
	coordinate ConsumerPartition
	action     ConsumerPartitionControl
	assigned   bool
}

// AllApplied 业务作用：确认报告中每个明确请求的目标都完成了原操作。
// 参数说明: 无。
// 返回：非空报告中全部目标成功时为真。
func (r ConsumerControlReport) AllApplied() bool {
	if len(r.Outcomes) == 0 {
		return false
	}
	for _, outcome := range r.Outcomes {
		if outcome != ConsumerControlApplied {
			return false
		}
	}
	return true
}

// ControlPartitions 业务作用：在固定来源中找到原逻辑组并执行逐目标控制。
// 参数说明：
// - ctx：全部目标的共同期限。
// - group：已经由此来源拥有的实际 Kafka 组名。
// - actions：一到四千零九十六个分区及各自的操作。
// 返回：当次原组的独立结论，关闭、配置无效或未拥有此组时拒绝。
func (s *Source) ControlPartitions(ctx context.Context, group string, actions map[ConsumerPartition]ConsumerPartitionControl) (ConsumerControlReport, error) {
	if s == nil || s.state == nil {
		return ConsumerControlReport{}, ErrClosed
	}
	if err := ValidateConsumerGroup(group); err != nil {
		return ConsumerControlReport{}, err
	}
	source := s.state
	source.consumerMu.Lock()
	if source.admission.Load() {
		source.consumerMu.Unlock()
		return ConsumerControlReport{}, ErrClosed
	}
	owner := source.consumers[group]
	source.consumerMu.Unlock()
	if owner == nil {
		return ConsumerControlReport{}, ErrConsumerGroupMissing
	}
	bound := ConsumerGroup{state: owner}
	return bound.ControlPartitions(ctx, actions)
}

// ControlPartitions 业务作用：在同一冻结 Kafka 分配下逐目标执行混合控制，保留已知部分成功。
// 参数说明：
// - ctx：全部位置核验与状态应用共用的期限。
// - actions：各分区的确定控制方式及必要参数。
// 返回：每个目标的独立结论。任一声明无效时不开始变更，成员变化后不沿用新 owner。
func (g *ConsumerGroup) ControlPartitions(ctx context.Context, actions map[ConsumerPartition]ConsumerPartitionControl) (ConsumerControlReport, error) {
	if g == nil || g.state == nil {
		return ConsumerControlReport{}, ErrClosed
	}
	if ctx == nil || len(actions) == 0 || len(actions) > maxReplayPartitions {
		return ConsumerControlReport{}, ErrConfig
	}
	targets := make([]consumerControlTarget, 0, len(actions))
	for coordinate, action := range actions {
		if !kafkaIdentity(coordinate.Topic, 249) || coordinate.Partition < 0 ||
			action.Operation < ConsumerControlPause || action.Operation > ConsumerControlCommitted ||
			action.Value < 0 || action.Value != 0 && action.Operation != ConsumerControlSeek &&
			action.Operation != ConsumerControlTimestamp {
			return ConsumerControlReport{}, ErrConfig
		}
		targets = append(targets, consumerControlTarget{
			coordinate: coordinate,
			action:     action,
		})
	}
	slices.SortFunc(targets, func(first, second consumerControlTarget) int {
		return compareKafkaPartition(first.coordinate, second.coordinate)
	})
	s := g.state
	s.mu.Lock()
	if s.closing || s.source.admission.Load() {
		s.mu.Unlock()
		return ConsumerControlReport{}, ErrClosed
	}
	// 冻结一次实际成员和本地分配代次。后续单次控制应用前都核对两份证据。
	owner := consumerControlOwner{
		assignment: s.assignment,
		member:     s.member,
	}
	for index := range targets {
		_, targets[index].assigned = s.partitions[targets[index].coordinate]
	}
	s.mu.Unlock()
	budget, cancel := context.WithTimeout(ctx, min(s.requestTimeout, 5*time.Minute))
	defer cancel()
	report := ConsumerControlReport{
		Source:   s.source.name,
		Group:    s.config.Group,
		Outcomes: make(map[ConsumerPartition]ConsumerControlOutcome, len(targets)),
	}
	var ownerLost bool
	for _, target := range targets {
		outcome := ConsumerControlNotApplied
		if ownerLost || !target.assigned {
			outcome = ConsumerControlOwnerChanged
		} else if budget.Err() == nil {
			err := g.applyConsumerControl(budget, target, &owner)
			switch {
			case err == nil:
				outcome = ConsumerControlApplied
			case errors.Is(err, ErrConsumerAssignment), errors.Is(err, ErrClosed):
				// 原生协调器可能早于本地回调拒绝成员。一次明确失权就封存本轮原成员的后续目标。
				ownerLost = true
				outcome = ConsumerControlOwnerChanged
			}
		}
		report.Outcomes[target.coordinate] = outcome
	}
	s.recordConsumerControlReport(report)
	return report, nil
}

// matchesControlOwner 业务作用：在组锁内判定报告绑定的成员和本地分配仍有权控制原分区。
// 参数说明：
// - owner：报告最初冻结的原成员，原直接控制路径为空。
// 返回：当前权威与冻结证据一致时为真，未完成分配或失权时拒绝。
func (s *consumerState) matchesControlOwner(owner *consumerControlOwner) bool {
	return owner == nil || owner.member.member != "" &&
		s.assignment == owner.assignment && s.member == owner.member && s.partitions != nil
}

// applyConsumerControl 业务作用：按原输入选择逐目标操作，复用实际暂停与 native 定位的权威门禁。
// 参数说明：
// - ctx：报告总预算的取消范围。
// - target：配置检查通过的唯一确定分区及操作。
// - owner：报告最初冻结的组权威。
// 返回：原成员已经应用的结果，未能取得实际门禁时保留该目标旧状态。
func (g *ConsumerGroup) applyConsumerControl(ctx context.Context, target consumerControlTarget, owner *consumerControlOwner) error {
	var mode consumerSeekMode
	switch target.action.Operation {
	case ConsumerControlPause, ConsumerControlResume:
		return g.setOperatorPause(ctx, target.action.Operation == ConsumerControlPause, []ConsumerPartition{target.coordinate}, owner)
	case ConsumerControlSeek:
		mode = consumerSeekAbsolute
	case ConsumerControlBeginning:
		mode = consumerSeekBeginning
	case ConsumerControlEnd:
		mode = consumerSeekEnd
	case ConsumerControlTimestamp:
		mode = consumerSeekTime
	case ConsumerControlCommitted:
		mode = consumerSeekCommitted
	}
	return g.seekConsumerTargets(ctx, mode, []consumerSeekTarget{
		{
			coordinate: target.coordinate,
			value:      target.action.Value,
		},
	}, owner)
}
