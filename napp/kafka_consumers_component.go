package napp

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"nasa/nafka"
	"nasa/natelemetry"
)

const KafkaConsumersResource = "consumers"

var (
	ErrKafkaConsumerBinding    = errors.New("napp: invalid managed Kafka consumer declaration")
	ErrKafkaConsumersReadiness = errors.New("napp: Kafka group readiness failed")
)

// KafkaConsumerBinding 声明由应用拥有的消费组及开放业务前必须满足的真实分配条件。
type KafkaConsumerBinding struct {
	Source    string
	Config    nafka.ConsumerConfig
	Readiness nafka.ConsumerReadyRequirement
}

// KafkaConsumers 提供已启用的受管消费组，原 owner 由应用持有。
type KafkaConsumers interface {
	// Consumer 业务作用：按精确来源与真实组名借用当前应用的原消费实例。
	// 参数说明：
	// - source：具体 Kafka 来源名称。
	// - group：已经登记并满足就绪条件的消费组名。
	// 返回：原组的业务视图；应用未就绪、停止或登记缺失时拒绝。
	Consumer(source, group string) (KafkaConsumer, error)
}

// KafkaConsumer 提供受管组的业务操作，关闭与物理排干由组件独占。
type KafkaConsumer interface {
	// Next 业务作用：从真实分配领取一条原文。
	// 参数说明：
	// - ctx：本次调用的等待范围。
	// 返回：当前分配的真实记录或其停止原因。
	Next(ctx context.Context) (nafka.ConsumerRecord, error)
	// DispatchNext 业务作用：按冻结路由处理当前实际原文。
	// 参数说明：
	// - ctx：本次实际派发与处理范围。
	// 返回：原记录与真实处理结果，失败不确认位点。
	DispatchNext(ctx context.Context) (nafka.ConsumerRecord, error)
	// Acknowledge 业务作用：使用真实派发凭据确认普通原文的业务处理。
	// 参数说明：
	// - record：原组在同一代次真实交付的记录。
	// 返回：权威仍有效且确认完成时成功。
	Acknowledge(record nafka.ConsumerRecord) error
	// Commit 业务作用：让原 group 将实际安全前缀推进到 Kafka。
	// 参数说明：
	// - ctx：本次提交的准入范围。
	// - partition：当前实际分配的目标分区。
	// 返回：由原消费 owner 持有的提交收据或已失权等错误。
	Commit(ctx context.Context, partition nafka.ConsumerPartition) (*nafka.OffsetCommitReceipt, error)
	// SendDeadLetter 业务作用：向原配置的死信主题转交业务无法处理的真实记录。
	// 参数说明：
	// - ctx：死信准入和准备范围。
	// - record：来自原组及当前分配的真实原文。
	// - reason：业务声明的有限处置类别。
	// 返回：实际接管时返回确认收据。未得到确认不能推进源位点。
	SendDeadLetter(ctx context.Context, record nafka.ConsumerRecord, reason nafka.DeadLetterReason) (*nafka.DeadLetterReceipt, error)
	// Snapshot 业务作用：读取原组当前分配与真实状态。
	// 参数说明: 无。
	// 返回：独立的状态及关闭事实。
	Snapshot() nafka.ConsumerSnapshot
	// Readiness 业务作用：以原 owner 的实际分配、保护和在途状态判定明确要求。
	// 参数说明：
	// - requirement：需要确认的分配范围。
	// 返回：同次健康事实及稳定原因，不持久化确认。
	Readiness(requirement nafka.ConsumerReadyRequirement) (nafka.ConsumerReadyStatus, error)
}

// KafkaBatchConsumer 提供同一受管组的批操作，原组件保有关闭和物理排干责任。
type KafkaBatchConsumer interface {
	KafkaConsumer
	// NextBatch 业务作用：从原组当前实际分配领取同分区的有界原文批。
	// 参数说明：
	// - ctx：本次调用的等待范围。
	// - limits：本次可领取的记录和原文字节额度。
	// 返回：当前分配交付的原批凭据，容量不足或原组停止时返回对应错误。
	NextBatch(ctx context.Context, limits nafka.ConsumerBatchLimits) ([]nafka.ConsumerRecord, error)
	// DispatchBatch 业务作用：按原组已冻结的批路由执行当前分区的连续输入。
	// 参数说明：
	// - ctx：本次派发及业务处理的期限。
	// - limits：本次可派发的记录和原文字节额度。
	// 返回：原分配实际交付的记录及业务结果，原组核对最终确认权威。
	DispatchBatch(ctx context.Context, limits nafka.ConsumerBatchLimits) ([]nafka.ConsumerRecord, error)
	// AcknowledgeBatch 业务作用：将已实际处理的整批原凭据交给原组核验并确认。
	// 参数说明：
	// - records：同分区按实际交付顺序排列的原凭据。
	// 返回：整批拥有确认权时登记安全前缀，任何凭据失效或缺失时拒绝。
	AcknowledgeBatch(records []nafka.ConsumerRecord) error
}

// KafkaControlledConsumer 提供受应用准入保护的逐分区控制。
type KafkaControlledConsumer interface {
	KafkaConsumer
	// ControlPartitions 业务作用：让应用开放期间借用的原组执行逐分区控制。
	// 参数说明：
	// - ctx：整次混合控制共用的期限。
	// - actions：目标分区及其各自的操作。
	// 返回：原组对各目标的结论，应用关闭准入或声明无效时拒绝。
	ControlPartitions(ctx context.Context, actions map[nafka.ConsumerPartition]nafka.ConsumerPartitionControl) (nafka.ConsumerControlReport, error)
}

type kafkaConsumerKey struct {
	source string
	group  string
}

type managedKafkaGroup struct {
	consumer    *nafka.ConsumerGroup
	requirement nafka.ConsumerReadyRequirement
}

type managedKafkaConsumers struct {
	gate   *Gate
	groups atomic.Pointer[map[kafkaConsumerKey]*nafka.ConsumerGroup]
}

type kafkaConsumerOperations interface {
	KafkaBatchConsumer
	KafkaControlledConsumer
}

type borrowedKafkaConsumer struct {
	kafkaConsumerOperations
	gate *Gate
}

// ControlPartitions 业务作用：在每次控制前复验应用准入，避免长时间保留的业务句柄在停机后发起新控制。
// 参数说明：
// - ctx：原消费组核验及应用操作的期限。
// - actions：确切的分区和对应控制方式。
// 返回：获准后由原组报告真实结局，应用已关闭准入时返回生命周期错误。
func (c borrowedKafkaConsumer) ControlPartitions(ctx context.Context, actions map[nafka.ConsumerPartition]nafka.ConsumerPartitionControl) (nafka.ConsumerControlReport, error) {
	if err := c.gate.Admit(func() error {
		return nil
	}); err != nil {
		return nafka.ConsumerControlReport{}, err
	}
	// 只在线性化门禁内受理。实际 broker 查询留给原组，应用可以独立关闭后续准入。
	return c.kafkaConsumerOperations.ControlPartitions(ctx, actions)
}

// freezeKafkaConsumerBindings 业务作用：固定来源、订阅、单组就绪条件及独立回调列表，避免启动中途采用可变配置。
// 参数说明：
// - plan：允许这些组读取的原来源计划。
// - bindings：候选组、订阅与就绪声明。
// 返回：按来源和组名稳定排序的独立声明。不重复声明 group 或对未订阅主题要求就绪。
func freezeKafkaConsumerBindings(plan *KafkaSourcePlan, bindings []KafkaConsumerBinding) ([]KafkaConsumerBinding, error) {
	if len(bindings) == 0 {
		return nil, nil
	}
	if !plan.fields.Enabled || len(bindings) > len(plan.fields.Sources)*64 {
		return nil, ErrKafkaConsumerBinding
	}
	sources := make(map[string]KafkaSourceDeclaration, len(plan.fields.Sources))
	for _, declaration := range plan.fields.Sources {
		sources[declaration.Name] = declaration
	}
	seen := make(map[kafkaConsumerKey]struct{}, len(bindings))
	counts := make(map[string]int, len(sources))
	result := make([]KafkaConsumerBinding, 0, len(bindings))
	for _, binding := range bindings {
		declaration, exists := sources[binding.Source]
		configured := declaration.Config.Producer.Topics
		group, groupErr := declaration.Config.ResolvedConsumerGroup(binding.Config)
		// 明确委托给其它协议的来源不登记普通消费组，防止出现两个所有者争用同一客户端。
		if !exists || declaration.ConsumersDisabled || declaration.ProducerProbeTopic != "" || counts[binding.Source] >= 64 || groupErr != nil ||
			binding.Readiness.Validate() != nil || len(binding.Config.Topics) == 0 || len(binding.Config.Topics) > len(configured) {
			return nil, ErrKafkaConsumerBinding
		}
		// 应用去重、就绪与业务借用使用同一实际组名，后续不再读取外部广播配置。
		binding.Config.Group = group
		binding.Config.Broadcast = nil
		key := kafkaConsumerKey{
			source: binding.Source,
			group:  binding.Config.Group,
		}
		if _, duplicate := seen[key]; duplicate {
			return nil, ErrKafkaConsumerBinding
		}
		seen[key] = struct{}{}
		counts[binding.Source]++
		binding.Config.Topics = slices.Clone(binding.Config.Topics)
		slices.Sort(binding.Config.Topics)
		for index, topic := range binding.Config.Topics {
			if !slices.Contains(configured, topic) || index > 0 && binding.Config.Topics[index-1] == topic {
				return nil, ErrKafkaConsumerBinding
			}
		}
		for _, topic := range binding.Readiness.Topics {
			if _, found := slices.BinarySearch(binding.Config.Topics, topic); !found {
				return nil, ErrKafkaConsumerBinding
			}
		}
		for _, partition := range binding.Readiness.Partitions {
			if _, found := slices.BinarySearch(binding.Config.Topics, partition.Topic); !found {
				return nil, ErrKafkaConsumerBinding
			}
		}
		binding.Config.Routes = slices.Clone(binding.Config.Routes)
		if retry := binding.Config.Retry; retry != nil {
			frozen := *retry
			binding.Config.Retry = &frozen
		}
		if recovery := binding.Config.Recovery; recovery != nil {
			frozen := *recovery
			binding.Config.Recovery = &frozen
		}
		if deadLetter := binding.Config.DeadLetter; deadLetter != nil {
			frozen := *deadLetter
			binding.Config.DeadLetter = &frozen
		}
		binding.Readiness.Topics = slices.Clone(binding.Readiness.Topics)
		binding.Readiness.Partitions = slices.Clone(binding.Readiness.Partitions)
		result = append(result, binding)
	}
	slices.SortFunc(result, func(left, right KafkaConsumerBinding) int {
		if order := cmp.Compare(left.Source, right.Source); order != 0 {
			return order
		}
		return cmp.Compare(left.Config.Group, right.Config.Group)
	})
	return result, nil
}

// startConsumers 业务作用：绑定同应用记录器并启动全部实际组，业务准入前同轮核对全部就绪规则。
// 参数说明：
// - ctx：从原应用启动继承的共同期限。
// - health：本代来源持有的运行期健康凭据。
// 返回：全部实际组就绪才发布原组视图。部分成功的组由同一目录关闭回收，不保留半张业务表。
func (o *kafkaSourcesOwner) startConsumers(ctx context.Context, health *kafkaHealthMonitor) error {
	if len(o.bindings) == 0 {
		return nil
	}
	if ctx == nil {
		return ErrKafkaConsumersReadiness
	}
	directory := o.directory.Load()
	if directory == nil || o.consumers == nil {
		return ErrClosed
	}
	var recorder natelemetry.SpanRecorder
	if app := o.application.Load(); app != nil {
		// Prepare 屏障完成后，同代遥测资源已登记。组启动只借写入资格，导出器由应用在排干后关闭。
		if telemetry, err := lookupRegisteredInitializerHandle[*Telemetry](app.directory, TelemetryInitializer, telemetryRuntimeResource); err == nil {
			recorder = (*telemetry.value).Recorder()
		}
	}
	groups := make(map[kafkaConsumerKey]*nafka.ConsumerGroup, len(o.bindings))
	ready := make([]managedKafkaGroup, 0, len(o.bindings))
	for _, binding := range o.bindings {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%w: %w", ErrKafkaConsumersReadiness, err)
		}
		config := binding.Config
		if config.SpanRecorder == (natelemetry.SpanRecorder{}) {
			config.SpanRecorder = recorder
		}
		// 原目录接管每个已启动实例。若后继组失败，应用关停原目录仍可排干前缀。
		consumer, err := directory.StartConsumer(binding.Source, config)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrKafkaConsumersReadiness, err)
		}
		groups[kafkaConsumerKey{
			source: binding.Source,
			group:  binding.Config.Group,
		}] = consumer
		managed := managedKafkaGroup{
			consumer:    consumer,
			requirement: binding.Readiness,
		}
		ready = append(ready, managed)
		healthSource := health.bySource[binding.Source]
		healthSource.groups = append(healthSource.groups, managed)
	}
	if err := waitKafkaConsumerReadiness(ctx, ready); err != nil {
		return fmt.Errorf("%w: %w", ErrKafkaConsumersReadiness, err)
	}
	if o.stopping.Load() {
		return ErrClosed
	}
	// 完整组表只发布一次，业务还必须等待原应用 Gate 开放。
	o.consumers.groups.Store(&groups)
	return nil
}

// waitKafkaConsumerReadiness 业务作用：每轮读取所有实际组状态，拒绝锁存发生变化的早先就绪结果。
// 参数说明：
// - ctx：所有组共用的原启动截止范围。
// - groups：已经取得真实所有者的全部组及各自原要求。
// 返回：同轮都满足时成功，失败、硬保护或已停止立即结束。等待从不发布部分组。
func waitKafkaConsumerReadiness(ctx context.Context, groups []managedKafkaGroup) error {
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for {
		allReady := true
		for _, group := range groups {
			if err := ctx.Err(); err != nil {
				return err
			}
			status, err := group.consumer.Readiness(group.requirement)
			if err != nil {
				return err
			}
			switch status.Reason {
			case nafka.ConsumerReadyFailed:
				return nafka.ErrConsume
			case nafka.ConsumerReadyProtected:
				return nafka.ErrConsumerHalted
			case nafka.ConsumerReadyStopping, nafka.ConsumerReadyStopped:
				return nafka.ErrClosed
			}
			allReady = allReady && status.Ready()
		}
		if allReady {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
}

// Consumer 业务作用：从已完成真实应用启动的原组表借用业务视图，关闭仍属于来源目录。
// 参数说明：
// - source：原 Kafka 来源名称。
// - group：已经登记的实际组名。
// 返回：只含业务操作的借用视图。应用未就绪、关闭或登记缺失时拒绝。
func (r *managedKafkaConsumers) Consumer(source, group string) (KafkaConsumer, error) {
	var result KafkaConsumer
	err := r.gate.Admit(func() error {
		groups := r.groups.Load()
		if groups == nil {
			return ErrResourceMissing
		}
		actual := (*groups)[kafkaConsumerKey{
			source: source,
			group:  group,
		}]
		if actual == nil {
			return ErrResourceMissing
		}
		result = borrowedKafkaConsumer{
			kafkaConsumerOperations: actual,
			gate:                    r.gate,
		}
		return nil
	})
	return result, err
}
