package napp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"nasa/nafka"
)

const KafkaSourcesResource = "sources"

var ErrKafkaSourcesReadiness = errors.New("napp: Kafka source metadata readiness failed")

// KafkaSourcesOptions 声明一个应用所有的 Kafka 目录和受管 Admin 权限。
type KafkaSourcesOptions struct {
	Name            string
	Plan            *KafkaSourcePlan
	AllowAdminWrite bool
	Groups          []KafkaConsumerBinding
}

// KafkaSources 是应用内可借用的来源目录，关闭由组件独占。
type KafkaSources interface {
	// Source 业务作用：在当前共享准入下绑定精确 Kafka 来源。
	// 参数说明：
	// - name：已声明 Kafka 来源名称。
	// 返回：已绑定来源的视图，未知名称、准备中或关闭时拒绝。
	Source(name string) (*nafka.SourceHandle, error)
	// Default 业务作用：以默认来源的显式名称取得业务句柄。
	// 参数说明: 无。
	// 返回：原 default 来源，未声明时不回退到其它来源。
	Default() (*nafka.SourceHandle, error)
	// Snapshot 业务作用：观察该应用所拥有的原 Kafka 目录的最新状态。
	// 参数说明: 无。
	// 返回：独立来源和通道状态及实际关闭进度。
	Snapshot() nafka.SourcesSnapshot
}

type kafkaSourcesOwner struct {
	plan            KafkaSourcePlan
	allowAdminWrite bool
	bindings        []KafkaConsumerBinding
	consumers       *managedKafkaConsumers
	application     atomic.Pointer[Application]
	health          atomic.Pointer[kafkaHealthMonitor]
	prepared        atomic.Bool
	stopping        atomic.Bool
	directory       atomic.Pointer[nafka.Sources]
}

type managedKafkaSources struct {
	directory     *nafka.Sources
	gate          *Gate
	readOnlyAdmin bool
	dedicated     map[string]struct{}
}

// NewKafkaSourcesComponent 业务作用：让应用使用相同生命周期管理 Kafka 来源准备、业务准入和实际排干。
// 参数说明：
// - options：固定的来源计划、组件名称及是否明确授予管理写入权；空名称采用 kafka。
// 返回：未启动的组件。目录先验证实际 broker 和由它负责的主题，禁用计划不登记资源。
func NewKafkaSourcesComponent(options KafkaSourcesOptions) (Component, error) {
	if options.Plan == nil || options.Plan.fields == nil {
		return Component{}, ErrKafkaSourcePlanInvalid
	}
	if options.Name == "" {
		options.Name = "kafka"
	}
	if !validResourceName(options.Name) {
		return Component{}, ErrKafkaSourcePlanInvalid
	}
	bindings, err := freezeKafkaConsumerBindings(options.Plan, options.Groups)
	if err != nil {
		return Component{}, err
	}
	owner := &kafkaSourcesOwner{
		plan:            *options.Plan,
		allowAdminWrite: options.AllowAdminWrite,
		bindings:        bindings,
	}
	return Component{
		Name:          options.Name,
		Prepare:       owner.prepare,
		Start:         owner.start,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
	}, nil
}

// prepare 业务作用：接管完整 Kafka 目录，在实际 broker 及主题均验证后才登记应用业务视图。
// 参数说明：
// - ctx：应用本轮的总启动期限，参与所有来源和主题观测。
// - scope：本组件的实际资源准备作用域。
// 返回：登记成功或显式关闭时通过，未通过时原目录仍保留给应用排干。专用来源的协议主题由取得权威的组件核对。
func (o *kafkaSourcesOwner) prepare(ctx context.Context, scope *Scope) error {
	if !validResourceScope(scope) || ctx == nil {
		return ErrResourceInvalid
	}
	app := scope.directory.application
	if app == nil || app.gate != scope.gate || scope.owner.prepareScope != scope {
		return ErrResourceInvalid
	}
	if !o.prepared.CompareAndSwap(false, true) {
		return ErrResourceRegistrationClosed
	}
	o.application.Store(app)
	directory, err := o.plan.Open(ctx)
	if err != nil || directory == nil {
		return err
	}
	// 先保留真实关闭责任，再执行可能失败的 broker 查询与应用资源发布。
	o.directory.Store(directory)
	if o.stopping.Load() {
		directory.StopAdmission()
		return ErrClosed
	}
	var probes sync.WaitGroup
	results := make([]error, len(o.plan.fields.Sources))
	dedicated := make(map[string]struct{})
	for index, declaration := range o.plan.fields.Sources {
		if declaration.ConsumersDisabled {
			dedicated[declaration.Name] = struct{}{}
		}
		probes.Go(func() {
			results[index] = probeKafkaSource(ctx, directory, declaration)
		})
	}
	// 等全部原生观测退出后按配置顺序报告首个失败，避免并发返回的顺序改变启动结论。
	probes.Wait()
	for _, err := range results {
		if err != nil {
			return err
		}
	}
	if o.stopping.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	health, err := prepareKafkaHealth(app, scope, directory, o.plan.fields.Sources)
	if err != nil {
		return err
	}
	o.health.Store(health)
	if err := Provide[KafkaSources](scope, KafkaSourcesResource, &managedKafkaSources{
		directory:     directory,
		gate:          scope.gate,
		readOnlyAdmin: !o.allowAdminWrite,
		dedicated:     dedicated,
	}); err != nil {
		return err
	}
	if len(o.bindings) == 0 {
		return nil
	}
	o.consumers = &managedKafkaConsumers{gate: scope.gate}
	return Provide[KafkaConsumers](scope, KafkaConsumersResource, o.consumers)
}

// probeKafkaSource 业务作用：用只读 Admin 确认 broker 身份与本组件拥有启动责任的实际主题。
// 参数说明：
// - ctx：多个来源与主题共用的原启动预算。
// - directory：已经由应用拥有的原 Kafka 目录。
// - declaration：对应原来源和批准主题集合。
// 返回：已有明确归属的事实符合条件时成功；查询缺失或拒绝返回就绪错误，始终不改变 broker。
func probeKafkaSource(ctx context.Context, directory *nafka.Sources, declaration KafkaSourceDeclaration) error {
	handle, err := directory.Source(declaration.Name)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrKafkaSourcesReadiness, err)
	}
	admin, err := handle.ReadOnlyAdmin().Admin()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrKafkaSourcesReadiness, err)
	}
	if _, err := admin.ClusterID(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrKafkaSourcesReadiness, err)
	}
	topics := declaration.Config.Producer.Topics
	if declaration.ConsumersDisabled {
		// 专用协议负责其主题契约和显式管理动作，以免普通来源探测抢在该协议之前拒绝待创建主题。
		topics = nil
		if declaration.ProducerProbeTopic != "" {
			topics = []string{declaration.ProducerProbeTopic}
		}
	}
	for _, topic := range topics {
		if _, err := admin.PartitionsFor(ctx, topic); err != nil {
			return fmt.Errorf("%w: %w", ErrKafkaSourcesReadiness, err)
		}
	}
	return nil
}

// stop 业务作用：在应用停止时同步撤销 Kafka 目录及所有已借出句柄的新准入。
// 参数说明: 无。
// 返回：无返回值；停止请求与原准备交接互相复验，已接管投递继续由原目录承担。
func (o *kafkaSourcesOwner) stop() {
	app := o.application.Load()
	if app == nil {
		return
	}
	// 只有原应用撤销业务资格时才停止该来源，失败的跨应用复用不能关闭现有连接。
	select {
	case <-app.Stopping():
	default:
		return
	}
	o.stopping.Store(true)
	if health := o.health.Load(); health != nil {
		health.cancel()
	}
	if directory := o.directory.Load(); directory != nil {
		directory.StopAdmission()
	}
}

// drain 业务作用：等待原目录内部的活动及真实 Kafka 连接都已退出。
// 参数说明：
// - ctx：应用此轮关闭剩余等待范围。
// 返回：已完成真实退出或本次等待错误，超时不会移交真实责任。
func (o *kafkaSourcesOwner) drain(ctx context.Context) error {
	if !o.stopping.Load() {
		return nil
	}
	if health := o.health.Load(); health != nil {
		if err := health.drain(ctx); err != nil {
			return err
		}
	}
	directory := o.directory.Load()
	if directory == nil {
		return nil
	}
	return directory.Close(ctx)
}

// Source 业务作用：在应用共享准入开放后取得精确 Kafka 来源，并保留原 Admin 能力边界。
// 参数说明：
// - name：用户要使用的确切来源。
// 返回：对应来源的借用句柄。应用准备中、停机或来源缺失时拒绝。
func (s *managedKafkaSources) Source(name string) (*nafka.SourceHandle, error) {
	var handle *nafka.SourceHandle
	err := s.gate.Admit(func() error {
		var err error
		handle, err = s.directory.Source(name)
		if err == nil && s.readOnlyAdmin {
			handle = handle.ReadOnlyAdmin()
		}
		return err
	})
	return handle, err
}

// Default 业务作用：通过当前应用门禁取得名为 default 的原来源。
// 参数说明: 无。
// 返回：默认来源的受管业务视图，缺失时返回原错误。
func (s *managedKafkaSources) Default() (*nafka.SourceHandle, error) {
	return s.Source(nafka.DefaultSource)
}

// Snapshot 业务作用：在准备和关闭期间也可以核对同一个实际 Kafka 目录状态。
// 参数说明: 无。
// 返回：独立快照，不允许通过观察行为取得生产或管理准入。
func (s *managedKafkaSources) Snapshot() nafka.SourcesSnapshot {
	return s.directory.Snapshot()
}
