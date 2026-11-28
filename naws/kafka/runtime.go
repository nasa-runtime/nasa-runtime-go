package kafka

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"nasa/nafka"
	"nasa/naws"
	proto "nasa/naws-proto"
)

// RuntimeState 表示受管 Kafka 双平面的生命周期。
type RuntimeState string

const (
	RuntimeCreated  RuntimeState = "created"
	RuntimeStarting RuntimeState = "starting"
	RuntimeRunning  RuntimeState = "running"
	RuntimeStopping RuntimeState = "stopping"
	RuntimeStopped  RuntimeState = "stopped"
	RuntimeFailed   RuntimeState = "failed"
)

// RuntimeSnapshot 保存双平面的生命周期、主题复核、实际组分配及来源排干证据。
type RuntimeSnapshot struct {
	State                       RuntimeState
	LastError                   error
	LastContractCheck           time.Time
	LastContractError           error
	ContractObservationFailures int
	Control                     nafka.ConsumerSnapshot
	Data                        nafka.ConsumerSnapshot
	Kafka                       nafka.SourceSnapshot
}

// Runtime 拥有单个长连接节点的 Kafka 来源、双平面和独立的业务准入状态。
type Runtime struct {
	config     RuntimeConfig
	contract   TopicContract
	limits     TopicContractLimits
	policy     *HeaderPolicy
	source     *nafka.Source
	admin      *nafka.KafkaAdmin
	control    *KafkaNotifier
	dataGroup  string
	deadLetter *nafka.DeadLetterConfig
	notifier   runtimeNotifier
	relay      runtimeRelay
	ctx        context.Context
	cancel     context.CancelFunc
	mu         sync.Mutex
	state      RuntimeState
	lastError  error
	audit      runtimeContractAudit
	dataRoute  nafka.ConsumerRoute
	dataOwner  *nafka.ConsumerGroup
	listener   *naws.RunningServer
	work       sync.WaitGroup
	done       chan struct{}
}

// NewRuntime 业务作用：在静态契约通过后，建立独占的 Kafka 来源和两个封闭的业务平面。
// 参数说明：
// - sourceConfig：独占 Kafka 来源的端点、身份及物理通道配置。
// - config：节点的独立消费组以及同一运行体的容量和等待条件。
// - contract：所用主题的启动条件，开发环境可明确授予创建权限。
// 返回：未启动的运行体，未修改主题或注册消费者。局部装配失败时归还已经建立的来源。
func NewRuntime(sourceConfig nafka.SourceConfig, config RuntimeConfig, contract TopicContract) (*Runtime, error) {
	layout, err := sourceConfig.Layout()
	if err != nil {
		return nil, err
	}
	plan, err := config.plan(layout, contract)
	if err != nil {
		return nil, err
	}
	source, err := nafka.NewSource(sourceConfig)
	if err != nil {
		return nil, err
	}
	runtime, err := newRuntime(source, config, contract, plan)
	if err != nil {
		// 刚创建且未交付的来源不能保留后台客户端，关闭不改变已有 broker 配置。
		_ = source.Close(context.Background())
	}
	return runtime, err
}

// NewRuntimeFromSource 业务作用：将已经独占取得的物理来源及其关闭责任交给长连接双平面。
// 参数说明：
// - source：由宿主独占移交的原 Kafka 来源，例如命名目录先前交付的所有权。
// - config：节点的控制、数据配置及全运行体容量和时限。
// - contract：运行体所需的主题与管理模式。
// 返回：验证原来源约束后交付未启动的运行体，沿用原连接。失败时关闭责任仍由来源所有者持有。
func NewRuntimeFromSource(source *nafka.Source, config RuntimeConfig, contract TopicContract) (*Runtime, error) {
	layout, err := source.Layout()
	if err != nil {
		return nil, err
	}
	plan, err := config.plan(layout, contract)
	if err != nil {
		return nil, err
	}
	return newRuntime(source, config, contract, plan)
}

// newRuntime 业务作用：使用原来源装配同一控制、数据、Admin 责任，保持所有入口关闭直到实际就绪。
// 参数说明：
// - source：持有原物理客户端和独立生产通道的来源。
// - config：节点的冻结运行条件。
// - contract：已核对的主题范围和创建或只读契约。
// - plan：从该来源实际约束得到的双平面计划。
// 返回：装配完整时接管来源，失败时原调用者保留真实关闭责任。
func newRuntime(source *nafka.Source, config RuntimeConfig, contract TopicContract, plan runtimePlan) (*Runtime, error) {
	contract.DeadLetters = slices.Clone(contract.DeadLetters)
	control, err := NewKafkaNotifier(source, KafkaControlConfig{
		Topic:        contract.Control.Name,
		Lane:         config.ControlLane,
		LocalNode:    config.LocalNode,
		Group:        config.ControlGroup,
		ReadyTimeout: config.ReadyTimeout,
	})
	if err != nil {
		return nil, err
	}
	publisher, err := NewKafkaDataPublisher(control, contract.Data.Name, config.DataLane, plan.policy)
	if err != nil {
		return nil, err
	}
	admin, err := source.Admin()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	runtime := &Runtime{
		config:    config,
		contract:  contract,
		limits:    plan.limits,
		policy:    plan.policy,
		source:    source,
		admin:     admin,
		control:   control,
		dataGroup: plan.dataGroup,
		ctx:       ctx,
		cancel:    cancel,
		state:     RuntimeCreated,
		done:      make(chan struct{}),
	}
	if config.DeadLetterSuffix != "" {
		runtime.deadLetter = &nafka.DeadLetterConfig{
			Suffix:           config.DeadLetterSuffix,
			Lane:             config.DeadLetterLane,
			MaxEvidenceBytes: config.DeadLetterEvidenceBytes,
		}
	}
	runtime.notifier.runtime = runtime
	runtime.relay = runtimeRelay{
		runtime:   runtime,
		publisher: publisher,
	}
	return runtime, nil
}

// Bind 业务作用：装配节点目录和本地发送器，持有两个实际消费组就绪后再开放服务端监听。
// 参数说明：
// - ctx：本次监听、主题准备与消费分配的取消范围，成功后运行体持有自身生命周期。
// - builder：尚未构建的宿主服务配置；当前运行体提供其集群控制、数据通道和就绪条件。
// - incarnation：宿主为本节点取得的真实代际，用于跨节点发布和旧来源判断。
// - sinks：允许 Kafka 路由显式选择的本地发送器集合，在装配期间保持稳定。
// 返回：已经开放接流的运行句柄。失败启动释放监听并进入来源排干；成功后的连接由运行句柄关闭。
func (r *Runtime) Bind(ctx context.Context, builder *naws.ServerBuilder, incarnation naws.Incarnation,
	sinks map[string]*naws.Sender) (*naws.RunningServer, error) {
	running, err := r.PrepareSuspended(ctx, builder, incarnation, sinks)
	if err == nil {
		err = ctx.Err()
		if err == nil {
			err = r.Activate()
		}
	}
	if err != nil {
		if running != nil {
			// 本入口只交付完整可用的监听，取消或失败后的监听仍由原运行体发出关停信号。
			running.Shutdown()
		}
		return nil, err
	}
	return running, nil
}

// PrepareSuspended 业务作用：准备同一节点的物理监听、来源围栏及两个 Kafka 平面，保留宿主接流屏障。
// 参数说明：
// - ctx：监听、主题契约和两个原生消费组共享的准备范围。
// - builder：尚未装配集群的服务配置；本运行体提供唯一控制和数据通道。
// - incarnation：已取得的节点代际。
// - sinks：可显式选择的本地发送器，准备成功后按当前配置冻结。
// 返回：实际 Kafka 分配就绪且监听保持挂起时成功。失败时非空句柄仍有排干责任；宿主通过本运行体激活。
func (r *Runtime) PrepareSuspended(ctx context.Context, builder *naws.ServerBuilder, incarnation naws.Incarnation,
	sinks map[string]*naws.Sender) (*naws.RunningServer, error) {
	if r == nil || r.source == nil || ctx == nil || builder == nil {
		return nil, nafka.ErrConfig
	}
	if builder.HasCluster() {
		// 同一监听只允许一个集群所有者；拒绝覆盖业务已经声明的收发及关闭责任。
		return nil, fmt.Errorf("%w: socket builder already declares cluster transport", nafka.ErrConfig)
	}
	if _, err := naws.ParseIncarnation(incarnation.String()); err != nil {
		// 未取得真实代际的节点无权开启 Kafka 控制和业务发送。
		return nil, err
	}
	r.mu.Lock()
	if r.state != RuntimeCreated {
		r.mu.Unlock()
		return nil, nafka.ErrClosed
	}
	// 先取得唯一启动责任，不能让同一控制组和数据组被另一个宿主监听重复接管。
	r.state = RuntimeStarting
	r.work.Add(1)
	r.mu.Unlock()
	defer r.work.Done()
	configured := *builder
	server, err := configured.Cluster(r.config.LocalNode, &r.notifier).
		ClusterIncarnation(incarnation).
		ClusterDataPublisher(&r.relay).
		ClusterReadyTimeout(r.config.ContractTimeout + r.config.ReadyTimeout).
		ClusterDegraded(false).
		Build()
	if err != nil {
		r.stop(err)
		return nil, err
	}
	route, err := r.localRoute(server.Sender(), sinks, server.KafkaSourceFence())
	if err != nil {
		r.stop(err)
		return nil, err
	}
	r.mu.Lock()
	// 在启动接收任务前冻结 Sender 白名单及同一节点目录的来源围栏。
	r.dataRoute = route
	r.mu.Unlock()
	operation, cancel := r.startupContext(ctx)
	defer cancel()
	running, err := server.PrepareSuspended(operation)
	if err != nil {
		r.stop(err)
		if canceled := ctx.Err(); canceled != nil {
			return running, canceled
		}
		// 内部失败先登记真实原因再撤销监听准备，不能用随后产生的取消覆盖实际失败。
		r.mu.Lock()
		cause := r.lastError
		r.mu.Unlock()
		if cause != nil {
			return running, cause
		}
		return running, err
	}
	r.mu.Lock()
	if r.state != RuntimeRunning || operation.Err() != nil {
		r.mu.Unlock()
		// 关闭先取得生命周期权时，已经准备的端口仍归本调用收尾，不能交给宿主开放。
		running.Shutdown()
		if err := ctx.Err(); err != nil {
			return running, err
		}
		return running, nafka.ErrClosed
	}
	// 提交准备事实后保留挂起监听，最终接流由宿主通过原运行体重新取得资格。
	r.listener = running
	r.mu.Unlock()
	return running, nil
}

// Activate 业务作用：宿主达到业务屏障后，通过拥有两个 Kafka 平面的同一运行体开放物理监听。
// 参数说明: 无。
// 返回：当前准备成功且 Kafka 运行资格未被撤销时成功；未准备、独立数据模式或已停机时拒绝。
func (r *Runtime) Activate() error {
	if r == nil {
		return nafka.ErrClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != RuntimeRunning || r.listener == nil {
		// 运行期契约失败或停机先取得权威时，旧宿主不能借用已准备端口恢复接流。
		return nafka.ErrClosed
	}
	r.listener.Activate()
	return nil
}

// start 业务作用：在原组接管之前落实主题契约，并按共享期限确认所需的实际主题分配。
// 参数说明：
// - preparation：主题和组分配准备共同受其取消约束，运行后的消费独立于这次等待。
// - parent：宿主集群持有控制回调的生命周期。
// - onMessage：送入节点目录的控制信封回调；独立数据模式为空。
// 返回：所有请求的独立组都就绪后开放 Kafka 发布。失败时保留原原因，调用方进入共同排干。
func (r *Runtime) start(preparation, parent context.Context, onMessage naws.OnMessageFunc) error {
	r.mu.Lock()
	if r.state != RuntimeStarting {
		r.mu.Unlock()
		return nafka.ErrClosed
	}
	route := r.dataRoute
	r.work.Add(1)
	r.mu.Unlock()
	defer r.work.Done()
	topics, cancelTopics := context.WithTimeout(preparation, r.config.ContractTimeout)
	// 启动管理操作必须先于消费注册，防止从未证明拓扑或容量的主题取得业务记录。
	err := r.contract.Enforce(topics, r.admin, r.limits)
	cancelTopics()
	if err != nil {
		return err
	}
	invalid := nafka.ConsumerRecordHalt
	if r.deadLetter != nil {
		invalid = nafka.ConsumerRecordDeadLetter
	}
	startup, cancelStartup := context.WithTimeout(preparation, r.config.ReadyTimeout)
	defer cancelStartup()
	if err := startup.Err(); err != nil {
		return err
	}
	data, err := r.source.StartConsumer(nafka.ConsumerConfig{
		Group:         r.dataGroup,
		Topics:        []string{r.contract.Data.Name},
		Start:         nafka.ConsumerLatest,
		MaxBytes:      r.config.ConsumerMaxBytes,
		Routes:        []nafka.ConsumerRoute{route},
		DeadLetter:    r.deadLetter,
		InvalidRecord: invalid,
		Unmatched:     nafka.ConsumerRecordSkip,
		Tombstones:    nafka.ConsumerTombstoneSkip,
		Retry: &nafka.ConsumerRetryConfig{
			MaxAttempts:            3,
			DeadLetterOnExhaustion: r.deadLetter != nil,
		},
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.dataOwner = data
	r.mu.Unlock()
	if onMessage != nil {
		if err := r.control.start(parent, onMessage, &controlStartup{
			ctx:           startup,
			maxBytes:      r.config.ConsumerMaxBytes,
			minPartitions: int(r.contract.Control.Partitions),
			deadLetter:    r.deadLetter,
			onExit:        r.stop,
		}); err != nil {
			return err
		}
		if err := r.waitAssigned(startup, data); err != nil {
			return err
		}
	} else if _, err := data.WaitReady(startup, nafka.ConsumerReadyRequirement{MinPartitions: int(r.contract.Data.Partitions)}); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := startup.Err(); err != nil {
		return err
	}
	if r.state != RuntimeStarting || parent.Err() != nil {
		return nafka.ErrClosed
	}
	// 只有契约和当前装配要求的原生分配全部满足时才发布运行状态。
	r.state = RuntimeRunning
	r.work.Add(1)
	go func() {
		defer r.work.Done()
		r.stop(consumeSocketGroup(r.ctx, data))
	}()
	if r.config.ContractCheckInterval != 0 {
		r.work.Add(1)
		go r.monitorContract()
	}
	return nil
}

// waitAssigned 业务作用：核对两组的实际分区范围，避免沿用另一组仍在等待期间已经撤销的就绪结论。
// 参数说明：
// - ctx：两个原生分配共享的准备期限。
// - data：已登记的唯一数据消费者。
// 返回：依次复验证明两组满足所用范围时成功。任何保护、失败或取消都保留原错误。
func (r *Runtime) waitAssigned(ctx context.Context, data *nafka.ConsumerGroup) error {
	r.control.mu.Lock()
	control := r.control.owner
	r.control.mu.Unlock()
	dataRange := nafka.ConsumerReadyRequirement{MinPartitions: int(r.contract.Data.Partitions)}
	controlRange := nafka.ConsumerReadyRequirement{MinPartitions: int(r.contract.Control.Partitions)}
	for {
		if _, err := data.WaitReady(ctx, dataRange); err != nil {
			return err
		}
		status, err := control.Readiness(controlRange)
		if err != nil {
			return err
		}
		if status.Ready() {
			return ctx.Err()
		}
		if _, err := control.WaitReady(ctx, controlRange); err != nil {
			return err
		}
	}
}

// Submit 业务作用：在双平面就绪期间经固定业务主题和数据通道提交原文。
// 参数说明：
// - ctx：本次原文接管范围。
// - record：待投递路由与正文；空主题采用本运行体数据主题，来源身份按固定规则核对。
// 返回：实际生产收据。非业务主题、未就绪、关停或路由超额时拒绝。
func (r *Runtime) Submit(ctx context.Context, record PushRecord) (*nafka.Receipt, error) {
	if r == nil {
		return nil, nafka.ErrClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != RuntimeRunning {
		return nil, nafka.ErrClosed
	}
	if record.Topic != "" && record.Topic != r.contract.Data.Name {
		// 对业务开放的入口只允许固定数据主题，避免绕过控制与死信的物理边界。
		return nil, nafka.ErrRecord
	}
	record.Topic = r.contract.Data.Name
	return r.relay.publisher.publisher.Submit(ctx, record)
}

// Snapshot 业务作用：观察受管生命周期、主题复核、两组实际分配和来源排干进度。
// 参数说明: 无。
// 返回：独立的各级采样；部分启动时尚未注册的组只提供冻结名称。
func (r *Runtime) Snapshot() RuntimeSnapshot {
	if r == nil || r.source == nil {
		return RuntimeSnapshot{}
	}
	r.mu.Lock()
	state, cause, audit, data := r.state, r.lastError, r.audit, r.dataOwner
	r.mu.Unlock()
	r.control.mu.Lock()
	control := r.control.owner
	r.control.mu.Unlock()
	snapshot := RuntimeSnapshot{
		State:                       state,
		LastError:                   cause,
		LastContractCheck:           audit.checkedAt,
		LastContractError:           audit.lastError,
		ContractObservationFailures: audit.observationFailures,
		Control:                     nafka.ConsumerSnapshot{Group: r.config.ControlGroup},
		Data:                        nafka.ConsumerSnapshot{Group: r.dataGroup},
		Kafka:                       r.source.Snapshot(),
	}
	if control != nil {
		snapshot.Control = control.Snapshot()
	}
	if data != nil {
		snapshot.Data = data.Snapshot()
	}
	return snapshot
}

// Shutdown 业务作用：撤销整个 Kafka 双平面的接管并等待各组回调和生产收据实际排干。
// 参数说明：
// - ctx：本次等待范围，与配置的关闭预算取更早截止点；结束等待后可再次查询或等待。
// 返回：来源及原任务全部退出时成功。宿主网络监听由 Bind 返回的运行句柄关闭。
func (r *Runtime) Shutdown(ctx context.Context) error {
	if r == nil || r.source == nil || ctx == nil {
		return nafka.ErrConfig
	}
	r.stop(nil)
	wait, cancel := context.WithTimeout(ctx, r.config.ShutdownTimeout)
	defer cancel()
	return r.Wait(wait)
}

// Wait 业务作用：让已发出停机信号的宿主持续观察同一次真实 Kafka 排干。
// 参数说明：
// - ctx：本次观察范围，不影响原运行体的收尾责任。
// 返回：来源与实际消费、控制及管理任务退出后为 nil，否则保留本次等待错误。
func (r *Runtime) Wait(ctx context.Context) error {
	if r == nil || r.source == nil || ctx == nil {
		return nafka.ErrConfig
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		// 实际退出与等待取消同时可见时，优先确认已完成的资源责任。
		select {
		case <-r.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// stop 业务作用：同步撤销双平面接管权，再交由唯一排干任务完成真实资源收尾。
// 参数说明：
// - cause：发起关停时确认的实际终止原因，正常关闭为空。
// 返回：无返回值。重复查询由同一次排干完成信号满足。
func (r *Runtime) stop(cause error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopLocked(cause)
}

// stopLocked 业务作用：已持有生命周期锁时撤销双平面业务，并登记唯一排干任务。
// 参数说明：
// - cause：当前刚确认的终止原因，正常关闭为空。
// 返回：无返回值。生命周期状态和撤销决定在同一个锁范围内发布。
func (r *Runtime) stopLocked(cause error) {
	switch r.state {
	case RuntimeStopping, RuntimeStopped, RuntimeFailed:
		return
	}
	// 先冻结发布准入，再取消控制及数据任务。旧调用无法在停机信号后重新接管记录。
	r.state = RuntimeStopping
	if cause != nil {
		r.state = RuntimeFailed
		r.lastError = cause
	}
	r.control.Shutdown()
	r.cancel()
	go r.drain()
}

// drain 业务作用：汇合原生 Kafka 和上层启动与消费任务的实际退出证据。
// 参数说明: 无。
// 返回：无返回值。释放所有资源后广播唯一完成信号，原启动或运行失败原因仍可读取。
func (r *Runtime) drain() {
	err := r.source.Close(context.Background())
	r.control.Wait()
	r.work.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state == RuntimeStopping {
		if err != nil {
			r.state = RuntimeFailed
			r.lastError = fmt.Errorf("Kafka socket runtime drain: %w", err)
		} else {
			r.state = RuntimeStopped
		}
	}
	close(r.done)
}

type runtimeNotifier struct {
	runtime *Runtime
}

// Start 业务作用：从原宿主集群取得控制回调并统一准备双平面。
// 参数说明：
// - parent：宿主集群控制生命周期。
// - onMessage：交给当前节点目录的已验证信封入口。
// 返回：完整就绪时成功；原契约或接管失败触发同一来源排干。
func (n *runtimeNotifier) Start(parent context.Context, onMessage naws.OnMessageFunc) error {
	err := n.runtime.start(n.runtime.ctx, parent, onMessage)
	if err != nil {
		n.runtime.stop(err)
	}
	return err
}

// Publish 业务作用：只在双平面运行期把控制信封交给独立控制通道。
// 参数说明：
// - payload：原始控制信封在调用完成前保持稳定。
// 返回：控制通道的实际接管结果；双平面未就绪或退出时关闭。
func (n *runtimeNotifier) Publish(payload []byte) naws.PublishOutcome {
	r := n.runtime
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != RuntimeRunning {
		return naws.PublishClosed
	}
	return r.control.Publish(payload)
}

// Shutdown 业务作用：宿主关闭时同步撤销共同 Kafka 的新接入权。
// 参数说明: 无。
// 返回：无返回值。实际退出由 Wait 等待。
func (n *runtimeNotifier) Shutdown() {
	n.runtime.stop(nil)
}

// Wait 业务作用：让宿主的优雅关闭等待同一个 Kafka 排干结果。
// 参数说明: 无。
// 返回：无返回值。原来源、消费者及管理任务全部退出后返回。
func (n *runtimeNotifier) Wait() {
	<-n.runtime.done
}

type runtimeRelay struct {
	runtime   *Runtime
	publisher *KafkaDataPublisher
}

// MatchesControl 业务作用：将受管中继限制在同一个双平面和逻辑节点。
// 参数说明：
// - notifier：宿主正在绑定的控制通知入口。
// - node：准备提供来源声明的逻辑节点。
// 返回：同一运行体的控制通知器和节点配对才允许装配。
func (p *runtimeRelay) MatchesControl(notifier naws.Notifier, node string) bool {
	return notifier == &p.runtime.notifier && node == p.runtime.config.LocalNode
}

// PublishClusterData 业务作用：在整个双平面就绪时从固定 data lane 转发跨节点原文。
// 参数说明：
// - source：节点目录绑定的来源与代际。
// - message：本次调用持有的业务信封，正文按原字节接管。
// - mode：接收端的长连接编码模式。
// - targets：显式逻辑节点，nil 表示广播。
// 返回：实际接管或有限拒绝状态，决不改从控制通道投递。
func (p *runtimeRelay) PublishClusterData(source naws.ClusterSource, message *proto.Message, mode proto.Mode,
	targets []string) naws.DataPublishOutcome {
	r := p.runtime
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != RuntimeRunning {
		return naws.DataPublishClosed
	}
	return p.publisher.PublishClusterData(source, message, mode, targets)
}
