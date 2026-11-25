package napp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nafka"
)

var ErrKafkaHealthMonitor = errors.New("napp: Kafka health monitor failed")

type kafkaHealthMonitor struct {
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	started  atomic.Bool
	sources  []*kafkaHealthSource
	bySource map[string]*kafkaHealthSource
}

type kafkaHealthSource struct {
	admin       *nafka.KafkaAdmin
	interval    time.Duration
	probeTopic  string
	contributor ReadinessContributor
	groups      []managedKafkaGroup
}

// parseKafkaMonitor 业务作用：把运行期探测周期和生产探针从原来源配置中冻结，不透传未知编排字段。
// 参数说明：
// - value：单个来源的原 container 配置。
// 返回：100 至 10000 毫秒的周期和可选主题。缺省周期为 500 毫秒，非法配置不产生探针。
func parseKafkaMonitor(value any) (time.Duration, string, error) {
	fields, ok := value.(map[string]any)
	if !ok {
		return 0, "", ErrKafkaSourcePlanInvalid
	}
	interval := 500 * time.Millisecond
	var topic string
	for key, value := range fields {
		switch key {
		case "monitor_interval_ms":
			milliseconds, ok := readKafkaProducerInteger(value, 10_000)
			if !ok || milliseconds < 100 {
				return 0, "", ErrKafkaSourcePlanInvalid
			}
			interval = time.Duration(milliseconds) * time.Millisecond
		case "readiness":
			readiness, ok := value.(map[string]any)
			if !ok || len(readiness) > 1 {
				return 0, "", ErrKafkaSourcePlanInvalid
			}
			for key, value := range readiness {
				var ok bool
				topic, ok = value.(string)
				if key != "producer_probe_topic" || !ok || topic == "" {
					return 0, "", ErrKafkaSourcePlanInvalid
				}
			}
		default:
			return 0, "", ErrKafkaSourcePlanInvalid
		}
	}
	return interval, topic, nil
}

// prepareKafkaHealth 业务作用：取得原来源只读管理视图，并一次登记应用自己的全部 Kafka 健康证据。
// 参数说明：
// - app：独占这些来源的原应用。
// - scope：本次组件准备作用域，用于归属健康证据。
// - directory：已通过初次真实 Kafka 查询的原来源目录。
// - declarations：按来源名排序的冻结声明。
// 返回：等待启动的探测责任。整批登记失败不发布部分来源，也不开始探测循环。
func prepareKafkaHealth(app *Application, scope *Scope, directory *nafka.Sources, declarations []KafkaSourceDeclaration) (*kafkaHealthMonitor, error) {
	sources := make([]*kafkaHealthSource, 0, len(declarations))
	bySource := make(map[string]*kafkaHealthSource, len(declarations))
	for _, declaration := range declarations {
		handle, err := directory.Source(declaration.Name)
		if err != nil {
			return nil, err
		}
		admin, err := handle.ReadOnlyAdmin().Admin()
		if err != nil {
			return nil, err
		}
		source := &kafkaHealthSource{
			admin:      admin,
			interval:   declaration.MonitorInterval,
			probeTopic: declaration.ProducerProbeTopic,
		}
		sources = append(sources, source)
		bySource[declaration.Name] = source
	}
	if err := registerKafkaReadiness(app, scope, declarations, sources); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &kafkaHealthMonitor{
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		sources:  sources,
		bySource: bySource,
	}, nil
}

// registerKafkaReadiness 业务作用：把冻结来源纳入已有应用内建目录，复用关键依赖的准入和新鲜度规则。
// 参数说明：
// - app：当前固定资源目录的原应用。
// - scope：成功进入的原准备阶段。
// - declarations：与来源监控位置一致的原 Kafka 声明。
// - sources：等待绑定不可移交贡献项的来源监控对象。
// 返回：应用停止、重名或超额时拒绝整批。锁内不执行网络或日志操作。
func registerKafkaReadiness(app *Application, scope *Scope, declarations []KafkaSourceDeclaration, sources []*kafkaHealthSource) error {
	app.mu.Lock()
	defer app.mu.Unlock()
	app.gate.mu.RLock()
	defer app.gate.mu.RUnlock()
	if app.stopping || app.gate.closed || scope.owner.prepareClosed.Load() {
		return ErrClosed
	}
	external := app.readiness
	if external != nil {
		external.mu.RLock()
		defer external.mu.RUnlock()
	}
	registry := app.initializerReadiness
	if registry == nil {
		registry = newReadinessRegistry(0)
		registry.applicationID = app.id
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	count := len(registry.entries) + len(sources)
	if external != nil {
		count += len(external.entries)
	}
	if count > MaxReadinessDependencies {
		return ErrReadinessPlan
	}
	names := make([]string, len(sources))
	for index, declaration := range declarations {
		name := "kafka." + declaration.Name
		if _, exists := registry.byName[name]; exists {
			return ErrReadinessPlan
		}
		if external != nil {
			if _, exists := external.byName[name]; exists {
				return ErrReadinessPlan
			}
		}
		names[index] = name
	}
	// 先通过所有身份和容量门禁，再统一登记 Unknown。应用恢复准入前必须收到真实证据。
	for index, source := range sources {
		slot := len(registry.entries)
		registry.byName[names[index]] = slot
		registry.entries = append(registry.entries, &readinessEntry{
			definition: ReadinessDependency{
				Component: scope.name,
				Name:      names[index],
				Policy: ReadinessPolicy{
					AffectsReady:      true,
					FailureThreshold:  1,
					RecoveryThreshold: 1,
					StaleAfter:        3 * source.interval,
				},
			},
		})
		source.contributor = ReadinessContributor{
			registry: registry,
			index:    slot,
		}
	}
	app.initializerReadiness = registry
	return nil
}

// start 业务作用：在共享 Gate 开放之前核对全部消费组，并将首轮健康和运行期监督归入原应用。
// 参数说明：
// - ctx：全部启动检查共享的原期限。
// 返回：健康和消费能力齐备后通过；失败时由原组件停止和排干。
func (o *kafkaSourcesOwner) start(ctx context.Context) error {
	health := o.health.Load()
	if health == nil {
		return nil
	}
	if err := o.startConsumers(ctx, health); err != nil {
		return err
	}
	if ctx == nil {
		return ErrKafkaHealthMonitor
	}
	health.started.Store(true)
	go health.run(o.application.Load())
	for _, source := range health.sources {
		if err := ctx.Err(); err != nil {
			return err
		}
		// 首次就绪来自已完成的全量元数据和本轮实际入组检查。周期任务只在应用开放后继续探测。
		if err := source.contributor.Observe(DependencyReady, ReadinessHealthy); err != nil {
			return err
		}
	}
	return nil
}

// run 业务作用：监督全部独立来源探测，慢 broker 的预算不能消耗其它来源的刷新机会。
// 参数说明：
// - app：原应用的生命周期和关键失败权威。
// 返回：所有探测和最后一次状态发布真实退出后通知组件排干。
func (m *kafkaHealthMonitor) run(app *Application) {
	defer close(m.done)
	var tasks sync.WaitGroup
	for _, source := range m.sources {
		tasks.Go(func() {
			source.run(m.ctx, app)
		})
	}
	tasks.Wait()
}

// run 业务作用：在同一 owner 上按固定周期复验真实 Kafka，失去当前证据时撤销应用接流。
// 参数说明：
// - ctx：该组件的运行期观察范围，退出请求会取消在途元数据探测。
// - app：原应用的运行与停机权威。
// 返回：原应用停止时撤销本来源就绪并退出；异常停止消费组交回原应用保护并收尾。
func (s *kafkaHealthSource) run(ctx context.Context, app *Application) {
	defer func() {
		_ = recover()
	}()
	defer func() {
		_ = s.contributor.Observe(DependencyNotReady, ReadinessUnavailable)
	}()
	defer func() {
		_ = recover()
		if app.Gate().Ready() {
			// 仍在运行时探测意外退出会留下失去监督的资源，先由原应用撤销全部业务资格。
			app.Fail(ErrKafkaHealthMonitor)
		}
	}()
	select {
	case <-app.Gate().Activation():
	case <-app.Stopping():
		return
	case <-ctx.Done():
		return
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-app.Stopping():
			return
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		state, reason, err := s.observe(ctx)
		if ctx.Err() != nil || !app.Gate().Ready() {
			// 已撤销应用准入时不把预期的消费者退出误记为运行期失败，也不发布迟到的成功。
			return
		}
		if err != nil {
			app.Fail(fmt.Errorf("%w: %w", ErrKafkaHealthMonitor, err))
			return
		}
		if err := s.contributor.Observe(state, reason); err != nil {
			return
		}
		timer.Reset(s.interval)
	}
}

// observe 业务作用：为受管组采集同轮当前权威，生产专用来源用有期限的只读查询验证 broker 可达。
// 参数说明：
// - ctx：由来源任务持有的原取消范围。
// 返回：健康状态、有限原因和可选关键终止错误。业务不可用的临时状态可在下一轮恢复。
func (s *kafkaHealthSource) observe(ctx context.Context) (DependencyState, ReadinessReason, error) {
	if len(s.groups) == 0 {
		probe, cancel := context.WithTimeout(ctx, s.interval)
		defer cancel()
		if err := s.probe(probe); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return DependencyNotReady, ReadinessProbeTimeout, nil
			}
			return DependencyNotReady, ReadinessUnavailable, nil
		}
		return DependencyReady, ReadinessHealthy, nil
	}
	allReady := true
	for _, group := range s.groups {
		status, err := group.consumer.Readiness(group.requirement)
		if err != nil {
			return DependencyNotReady, ReadinessUnavailable, err
		}
		switch status.Reason {
		case nafka.ConsumerReadyFailed:
			return DependencyNotReady, ReadinessUnavailable, nafka.ErrConsume
		case nafka.ConsumerReadyStopping, nafka.ConsumerReadyStopped:
			return DependencyNotReady, ReadinessUnavailable, nafka.ErrClosed
		}
		allReady = allReady && status.Ready()
	}
	if !allReady {
		return DependencyNotReady, ReadinessUnavailable, nil
	}
	return DependencyReady, ReadinessHealthy, nil
}

// probe 业务作用：以真实只读元数据验证指定主题或物理集群可达，永远不借探测创建目标。
// 参数说明：
// - ctx：本次探测可用的独立期限。
// 返回：集群身份可读或主题存在实际分区时通过，缺少证据时返回错误。
func (s *kafkaHealthSource) probe(ctx context.Context) error {
	if s.probeTopic == "" {
		_, err := s.admin.ClusterID(ctx)
		return err
	}
	partitions, err := s.admin.PartitionsFor(ctx, s.probeTopic)
	if err != nil {
		return err
	}
	if len(partitions) == 0 {
		return nafka.ErrObservation
	}
	return nil
}

// drain 业务作用：等已启动探测以及终态证据发布实际退出，期间保留原来源的关闭责任。
// 参数说明：
// - ctx：当前关闭尝试的剩余等待范围。
// 返回：监控从未启动或已全部退出时成功；期限耗尽只结束本次等待。
func (m *kafkaHealthMonitor) drain(ctx context.Context) error {
	if !m.started.Load() {
		return nil
	}
	select {
	case <-m.done:
		return nil
	default:
	}
	select {
	case <-m.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
