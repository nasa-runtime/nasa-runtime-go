package nafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const DefaultLane = "default"

var ErrLane = errors.New("Kafka producer lane is not configured")

// ProducerLaneOverride 修改命名 lane 的容量、时限或压缩。零值继承同一来源的默认 lane。
type ProducerLaneOverride struct {
	MaxRecords      int
	MaxBytes        int
	MaxRecordBytes  int
	RequestTimeout  time.Duration
	DeliveryTimeout time.Duration
	Compression     string
}

// SourceConfig 固定同一 Kafka 来源的生产 lane 与消费默认身份。
type SourceConfig struct {
	Producer             ProducerConfig
	Lanes                map[string]ProducerLaneOverride
	BroadcastInstanceID  string
	DefaultConsumerGroup string
}

// Source 持有同一 Kafka 来源中全部生产客户端的统一准入和关闭责任。
type Source struct {
	state *sourceState
}

type sourceState struct {
	name           string
	lanes          map[string]*Producer
	names          []string
	admission      sourceAdmission
	ownerClaimed   atomic.Bool
	layout         SourceLayout
	consumerGroups consumerGroupDefaults
	closeOnce      sync.Once
	done           chan struct{}

	observation   sourceObservation
	admin         sourceObservation
	health        sourceObservation
	consumerMu    sync.Mutex
	consumers     map[string]*consumerState
	transactions  map[string]*assignedTransaction
	replays       map[string]*replayTask
	replayWorkers int
	transferMu    sync.Mutex
	incoming      map[*replayTask]struct{}
}

type sourceAdmission struct {
	closed    atomic.Bool
	directory *atomic.Bool
}

// Load 业务作用：用同一检查核对物理来源与目录的停止准入边界。
// 参数说明: 无。
// 返回：来源已单独退役或所属目录已停止时为 true。
func (a *sourceAdmission) Load() bool {
	return a.closed.Load() || a.directory != nil && a.directory.Load()
}

type sourcePlan struct {
	name           string
	topics         map[string]struct{}
	lanes          map[string]ProducerConfig
	laneExplicit   map[string]bool
	names          []string
	consumerGroups consumerGroupDefaults
}

// SourceSnapshot 提供当前来源与独立 lane 的状态，Lanes 按名称排序。
type SourceSnapshot struct {
	Name    string
	Lanes   []ProducerSnapshot
	Closing bool
	Closed  bool
}

// ProducerLaneLimits 描述物理生产通道生效的队列和记录准入上限。
type ProducerLaneLimits struct {
	MaxRecords     int
	MaxBytes       int
	MaxRecordBytes int
}

// ProducerLane 是来源固定的发布句柄，生命周期由 Source 管理。
type ProducerLane struct {
	producer *Producer
}

// Validate 业务作用：在装配任何 Kafka 资源前核对完整来源及每个命名通道的有效约束。
// 参数说明: 无。
// 返回：所有通道可按同一冻结来源装配时成功；不创建客户端或访问 broker。
func (c SourceConfig) Validate() error {
	_, err := planSource(c)
	return err
}

// ProducerLimits 业务作用：为上层装配提供每个物理通道实际生效的容量，不重复解释继承和命名覆盖。
// 参数说明: 无。
// 返回：包括默认通道在内的独立容量表。来源配置非法时拒绝，不构造客户端或访问 broker。
func (c SourceConfig) ProducerLimits() (map[string]ProducerLaneLimits, error) {
	plan, err := planSource(c)
	if err != nil {
		return nil, err
	}
	return plan.producerLimits(), nil
}

// NewSource 业务作用：冻结同一来源的主题范围和生产 lane，每条 lane 拥有独立 Kafka 客户端及队列。
// 参数说明：
// - config：默认生产配置与命名 lane 覆盖。
// 返回：配置全部合法且每条客户端已构造时返回来源；任一失败时关闭已经构造的资源。
func NewSource(config SourceConfig) (*Source, error) {
	plan, err := planSource(config)
	if err != nil {
		return nil, err
	}
	return newSource(plan, nil)
}

// planSource 业务作用：冻结 Kafka 来源与全部 lane 的配置，验证各个范围和覆盖之间的约束。
// 参数说明：
// - config：配置的物理来源、主题和 lane。
// 返回：本地已校验的完整计划；配置无效时不会构造客户端。
func planSource(config SourceConfig) (sourcePlan, error) {
	base, topics, err := producerConfig(config.Producer)
	if err != nil {
		return sourcePlan{}, err
	}
	if len(config.Lanes) > 32 ||
		config.BroadcastInstanceID != "" && !validBroadcastGroupComponent(config.BroadcastInstanceID) ||
		config.DefaultConsumerGroup != "" && !validConsumerGroup(config.DefaultConsumerGroup) {
		return sourcePlan{}, ErrConfig
	}
	effective := make(map[string]ProducerConfig, len(config.Lanes)+1)
	effective[DefaultLane] = base
	names := make([]string, 0, len(config.Lanes)+1)
	names = append(names, DefaultLane)
	explicit := make(map[string]bool, len(config.Lanes))
	for name, override := range config.Lanes {
		if name == DefaultLane || !kafkaIdentity(name, 64) {
			return sourcePlan{}, fmt.Errorf("%w: lane name", ErrConfig)
		}
		lane, err := applyLaneOverride(base, override)
		if err != nil {
			return sourcePlan{}, err
		}
		effective[name] = lane
		explicit[name] = override.MaxRecords > 0 && override.MaxBytes > 0 && override.MaxRecordBytes > 0
		names = append(names, name)
	}
	slices.Sort(names)
	return sourcePlan{
		name:         base.Name,
		topics:       topics,
		lanes:        effective,
		laneExplicit: explicit,
		names:        names,
		consumerGroups: consumerGroupDefaults{
			group:               config.DefaultConsumerGroup,
			broadcastInstanceID: config.BroadcastInstanceID,
		},
	}, nil
}

// newSource 业务作用：将已验证的来源计划装配成独立物理 lane，并接入所属运行域的准入门禁。
// 参数说明：
// - plan：完整冻结的来源配置。
// - directory：多来源目录的共同停止准入信号；独立来源为空。
// 返回：物理来源；部分构造失败时归还此前创建的全部资源。
func newSource(plan sourcePlan, directory *atomic.Bool) (*Source, error) {
	state := &sourceState{
		name:           plan.name,
		lanes:          make(map[string]*Producer, len(plan.lanes)),
		names:          plan.names,
		admission:      sourceAdmission{directory: directory},
		layout:         plan.layout(),
		consumerGroups: plan.consumerGroups,
		done:           make(chan struct{}),
	}
	// 完整配置先通过核对，最后才交付来源句柄，避免业务取得只初始化了一部分的路由。
	for _, name := range plan.names {
		producer, err := newProducer(plan.lanes[name], plan.topics, name, &state.admission)
		if err != nil {
			// 构造失败时来源尚未对外开放，先回收已启动的连接和线程，再返回错误。
			state.startClose()
			<-state.done
			return nil, err
		}
		state.lanes[name] = producer
	}
	return &Source{state: state}, nil
}

// Lane 业务作用：取得冻结表中的具名生产句柄，保证错误名称不会路由到默认 lane。
// 参数说明：
// - name：DefaultLane 或显式声明的 lane 名称。
// 返回：共享对应 lane 的发布责任；没有该名称时返回 ErrLane。
func (s *Source) Lane(name string) (*ProducerLane, error) {
	if s == nil || s.state == nil {
		return nil, ErrClosed
	}
	producer, ok := s.state.lanes[name]
	if !ok {
		return nil, ErrLane
	}
	return &ProducerLane{producer: producer}, nil
}

// Submit 业务作用：按当前物理 lane 的额度接管记录，并遵守原来源共同的主题和关闭门禁。
// 参数说明：
// - ctx：本次准入范围。
// - record：在本调用结束前保持声明与数据稳定的记录。
// 返回：接管成功的独立收据或准入错误。
func (l *ProducerLane) Submit(ctx context.Context, record Record) (*Receipt, error) {
	if l == nil {
		return nil, ErrClosed
	}
	return l.producer.Submit(ctx, record)
}

// Snapshot 业务作用：观察单条物理 lane 的真实占用、交付和关闭进度。
// 参数说明: 无。
// 返回：当前 lane 的状态；空句柄返回零值。
func (l *ProducerLane) Snapshot() ProducerSnapshot {
	if l == nil {
		return ProducerSnapshot{}
	}
	return l.producer.Snapshot()
}

// Snapshot 业务作用：报告同一来源的准入状态及各物理 lane 的交付和关闭进度。
// 参数说明: 无。
// 返回：来源身份、共同状态及名称有序的独立 lane 快照。
func (s *Source) Snapshot() SourceSnapshot {
	if s == nil || s.state == nil {
		return SourceSnapshot{}
	}
	state := s.state
	snapshot := SourceSnapshot{
		Name:    state.name,
		Lanes:   make([]ProducerSnapshot, 0, len(state.names)),
		Closing: state.admission.Load(),
	}
	select {
	case <-state.done:
		snapshot.Closing = true
		snapshot.Closed = true
	default:
	}
	for _, name := range state.names {
		snapshot.Lanes = append(snapshot.Lanes, state.lanes[name].Snapshot())
	}
	return snapshot
}

// Close 业务作用：关闭消费、事务、回放、双向转发及生产 lane 的共同准入，并等待实际调用与连接退出。
// 参数说明：
// - ctx：本次关闭等待范围，超时后可以重复等待原关闭过程。
// 返回：全部物理客户端关闭后返回 nil，否则返回本次等待的上下文错误。
func (s *Source) Close(ctx context.Context) error {
	if s == nil || s.state == nil {
		return ErrClosed
	}
	if ctx == nil {
		return ErrConfig
	}
	state := s.state
	state.startClose()
	return waitDone(ctx, state.done)
}

// startClose 业务作用：关停原来源的准入，确保每个物理 lane 进入同一次排干。
// 参数说明: 无。
// 返回：无返回值；实际退出另由原完成信号通知。
func (s *sourceState) startClose() {
	// 先同步撤销本来源的所有入口，再启动物理排干。单来源退役不影响其它名称的业务资格。
	s.admission.closed.Store(true)
	s.closeOnce.Do(func() {
		go s.closeLanes()
	})
}

// closeLanes 业务作用：启动所有物理排干，避免一条 lane 的在途投递耽误其余 lane 的关闭。
// 参数说明: 无。
// 返回：无返回值。全部已构造的客户端真实退出后通知来源的关闭等待者。
func (s *sourceState) closeLanes() {
	s.closeConsumers()
	for _, producer := range s.lanes {
		producer.state.startClose()
	}
	s.observation.close()
	s.admin.close()
	s.health.close()
	for _, producer := range s.lanes {
		<-producer.state.done
	}
	close(s.done)
}

// applyLaneOverride 业务作用：合并同一来源的生产约束，保持物理 broker、主题范围和分区合同。
// 参数说明：
// - base：已冻结的默认配置。
// - override：命名 lane 的可选覆盖。
// 返回：约束有效的独立配置，非法组合拒绝整份来源。
func applyLaneOverride(base ProducerConfig, override ProducerLaneOverride) (ProducerConfig, error) {
	if override.MaxRecords != 0 {
		base.MaxRecords = override.MaxRecords
	}
	if override.MaxBytes != 0 {
		base.MaxBytes = override.MaxBytes
	}
	if override.MaxRecordBytes != 0 {
		base.MaxRecordBytes = override.MaxRecordBytes
	}
	if override.RequestTimeout != 0 {
		base.RequestTimeout = override.RequestTimeout
	}
	if override.DeliveryTimeout != 0 {
		base.DeliveryTimeout = override.DeliveryTimeout
	}
	if override.Compression != "" {
		base.Compression = override.Compression
	}
	if err := producerLimits(base); err != nil {
		return ProducerConfig{}, err
	}
	return base, nil
}
