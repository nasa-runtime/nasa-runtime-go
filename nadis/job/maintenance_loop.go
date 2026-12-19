package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

const MaxMaintenanceSourceBusyRounds = 3

var (
	ErrMaintenanceLoop          = errors.New("nadis/job: maintenance loop declaration rejected")
	ErrMaintenanceLoopBusy      = errors.New("nadis/job: maintenance loop owner still active")
	ErrMaintenanceLoopStopped   = errors.New("nadis/job: maintenance loop admission closed")
	ErrMaintenanceLoopUnknown   = errors.New("nadis/job: maintenance cycle exited unexpectedly")
	ErrMaintenanceLoopUnsettled = errors.New("nadis/job: maintenance publications require reconciliation")
	ErrMaintenanceSourceBudget  = errors.New("nadis/job: maintenance source pressure budget exhausted")
)

var maintenanceLoopSequence atomic.Uint64

type MaintenanceLoop struct {
	state *maintenanceLoopState
}

type MaintenanceLoopStatus struct {
	Started          bool
	Active           bool
	Stopped          bool
	Unsettled        bool
	Calling          bool
	Shards           int
	SourceBusyRounds int
	Attempts         uint64
	Cycles           uint64
	Created          uint64
	Adopted          uint64
	Promoted         uint64
	Recovered        uint64
}

type maintenanceLoopState struct {
	admission  *ordinaryAdmission
	profile    *runtimeProfileState
	schedule   *scheduleScannerState
	recovery   *runRecoveryScannerState
	mu         sync.Mutex
	id         uint64
	started    bool
	active     bool
	stopped    bool
	unsettled  bool
	calling    bool
	shards     []uint32
	nextPoll   []time.Time
	checkAt    []time.Time
	wake       chan struct{}
	readRetry  []runtimeControlRetryBudget
	cursor     int
	busyUntil  time.Time
	busyRounds int
	attempts   uint64
	cycles     uint64
	created    uint64
	adopted    uint64
	promoted   uint64
	recovered  uint64
	firstErr   error
	idle       chan struct{}
	stop       chan struct{}
	cancel     context.CancelFunc
	events     [8]nalog.EventGate
}

// NewMaintenanceLoop 业务作用：将原普通声明对应分片的调度、可见提升和到期租约恢复冻结为有界持久维护owner。
// 参数说明：
// - declarations：1至MaxRunRecoveryScannerDeclarations个本profile原普通声明，同名及Fanout拒绝；构造期间不得并发改写wrapper。
// 返回：未启动、未登记且不持有执行权的单生命期循环；来源、配置或原子批量预算不成立拒绝，不接管心跳、消费、分片领导权或客户端关闭。
func (p *RuntimeProfile) NewMaintenanceLoop(declarations []*ExecutorDeclaration) (*MaintenanceLoop, error) {
	return p.newMaintenanceLoop(declarations, false)
}

// newMaintenanceLoop 业务作用：装配原普通维护所有阶段，受管节点分别使用各 Redis 操作的有界预算。
// 参数说明：
// - declarations：原布局所绑定的普通执行器声明。
// - managed：由节点监督后续轮次，固定分片读失败预算并分别限制各阶段批量。
// 返回：合法时交付未运行的维护循环，不修改运行配置或其持久指纹。
func (p *RuntimeProfile) newMaintenanceLoop(declarations []*ExecutorDeclaration, managed bool) (*MaintenanceLoop, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	recovery, err := p.NewRunRecoveryScanner(declarations)
	if err != nil {
		return nil, ErrMaintenanceLoop
	}
	definitions := make([]*Definition, 0, len(declarations))
	shards := make([]uint32, 0, len(declarations))
	seen := make(map[uint32]bool, len(declarations))
	k := &Keyspace{state: p.state.layout.keyspace}
	for _, declaration := range declarations {
		d := declaration.state.definition
		definitions = append(definitions, &Definition{state: d})
		shard, err := k.ScheduleShard(d.description.Name)
		if err != nil {
			return nil, ErrMaintenanceLoop
		}
		if !seen[shard] {
			seen[shard] = true
			shards = append(shards, shard)
		}
	}
	schedule, err := p.newScheduleScanner(definitions, managed)
	if err != nil {
		return nil, ErrMaintenanceLoop
	}
	idle := make(chan struct{})
	close(idle)
	var readRetry []runtimeControlRetryBudget
	if managed {
		readRetry = make([]runtimeControlRetryBudget, len(shards))
	}
	return &MaintenanceLoop{state: &maintenanceLoopState{
		profile:   p.state,
		schedule:  schedule.state,
		recovery:  recovery.state,
		id:        maintenanceLoopSequence.Add(1),
		shards:    shards,
		nextPoll:  make([]time.Time, len(shards)),
		checkAt:   make([]time.Time, len(shards)),
		wake:      make(chan struct{}, 1),
		readRetry: readRetry,
		idle:      idle,
		stop:      make(chan struct{}),
	}}, nil
}

// Run 业务作用：显式监督固定单轮次责任，按原分片持续维护普通持久入口，全部真实I/O与日志结束后才交还生命周期。
// 参数说明：
// - ctx：循环生命期取消及可选总期限，每个实际分片轮次另共享最多30秒预算。
// 返回：正常停止真实排干时成功，固定故障或取消保持可识别，未知附ErrMaintenanceLoopUnsettled；不重发未知、启动Handler或清除持久责任。
func (l *MaintenanceLoop) Run(ctx context.Context) (err error) {
	if l == nil || l.state == nil {
		return ErrMaintenanceLoop
	}
	if ctx == nil || ctx.Err() != nil {
		return ErrLayoutContext
	}
	s := l.state
	if err = s.reserveMaintenanceLoop(); err != nil {
		s.observeMaintenanceLoop(err, false)
		return err
	}
	defer s.finishMaintenanceLoop()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrMaintenanceLoopUnknown
			s.stopMaintenanceLoop(true)
		}
		_, pending := s.maintenanceProtection()
		s.mu.Lock()
		s.unsettled = s.unsettled || pending
		pending, failure := s.unsettled, s.firstErr
		s.mu.Unlock()
		err = errors.Join(err, failure, ctx.Err())
		if pending {
			err = errors.Join(err, ErrMaintenanceLoopUnsettled)
		}
		s.observeMaintenanceLoop(err, true)
	}()
	err = s.runMaintenanceLoop(ctx)
	completed = true
	return err
}

// reserveMaintenanceLoop 业务作用：在同profile内保留唯一真实维护循环，避免竞争者交接尚未退出的周期及日志。
// 参数说明: 无。
// 返回：取得本生命期责任为nil；活动、停止或已结束句柄拒绝，不访问Redis或关闭健康owner。
func (s *maintenanceLoopState) reserveMaintenanceLoop() error {
	p := s.profile
	p.maintenanceMu.Lock()
	defer p.maintenanceMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.admission.closed() || s.started && !s.active {
		return ErrMaintenanceLoopStopped
	}
	// 节点已经保留的维护责任只能由其原子owner取得，不能与另一种节点或独立循环并行发布。
	if s.active || p.maintenanceLoop != nil || p.ordinaryNode != nil && p.ordinaryNode.maintenance != s || p.runtimeNode != nil && p.runtimeNode.maintenance != s {
		return ErrMaintenanceLoopBusy
	}
	// 唯一活动占用先于worker启动，直到其所有最终日志真实退出才允许其它句柄接替。
	p.maintenanceLoop = s
	s.started, s.active = true, true
	s.idle = make(chan struct{})
	return nil
}

// stopMaintenanceLoop 业务作用：先关闭本owner及私有子阶段新准入，再按需要协作取消，避免停止后进入新发布阶段。
// 参数说明：
// - force：父取消或异常时通知实际轮次，正常停止只等待已受理阶段完成。
// 返回：首次停止为true，重复为false；不撤销节点或关闭其它owner、客户端及已存在业务执行。
func (s *maintenanceLoopState) stopMaintenanceLoop(force bool) bool {
	s.mu.Lock()
	changed := !s.stopped
	// 子owner也必须先关门，已受理批次可以完成，但不能在取消与日志之前开放后续候选。
	s.schedule.mu.Lock()
	s.schedule.stopped = true
	s.schedule.mu.Unlock()
	s.recovery.mu.Lock()
	s.recovery.stopped = true
	s.recovery.mu.Unlock()
	if changed {
		s.admission.close()
		s.stopped = true
		close(s.stop)
	}
	cancel := s.cancel
	s.mu.Unlock()
	if force && cancel != nil {
		cancel()
	}
	return changed
}

// StopAdmission 业务作用：永久停止本循环后续分片与阶段，保留当前已受理批次及其真实日志责任。
// 参数说明: 无。
// 返回：幂等关门成功；正常停止不强制取消已受理命令，不注销节点或丢弃未知事实。
func (l *MaintenanceLoop) StopAdmission() error {
	if l == nil || l.state == nil {
		return ErrMaintenanceLoop
	}
	s := l.state
	if s.stopMaintenanceLoop(false) {
		jobLogger.Info("RedisJob maintenance admission stopped", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "loop_id", s.id, "operation", "maintenance_loop")
	}
	return nil
}

// finishMaintenanceLoop 业务作用：实际周期及循环最终日志全部退出后解除同profile唯一占用，不以等待取消交接未完成工作。
// 参数说明: 无。
// 返回：发布本生命期idle，保留已经关闭的准入与未知账本，不自动重新开放子owner。
func (s *maintenanceLoopState) finishMaintenanceLoop() {
	s.profile.maintenanceMu.Lock()
	s.mu.Lock()
	if s.profile.maintenanceLoop == s {
		s.profile.maintenanceLoop = nil
	}
	s.active = false
	close(s.idle)
	s.mu.Unlock()
	s.profile.maintenanceMu.Unlock()
}

// Wait 业务作用：等待本循环与所有真实子阶段及日志排干，不以超时清除可能已经发布或撤权的未知事实。
// 参数说明：
// - ctx：本次等待预算，可无deadline；未Run时idle不是未来启动屏障。
// 返回：真实idle且无未决时成功，取消保留实际责任并返回ctx错误，idle未决返回ErrMaintenanceLoopUnsettled。
func (l *MaintenanceLoop) Wait(ctx context.Context) error {
	if l == nil || l.state == nil {
		return ErrMaintenanceLoop
	}
	if ctx == nil {
		return ErrLayoutContext
	}
	s := l.state
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	select {
	case <-idle:
		_, pending := s.maintenanceProtection()
		if pending {
			return ErrMaintenanceLoopUnsettled
		}
		s.recoverMaintenanceLoop(6)
		return nil
	case <-ctx.Done():
		s.observeMaintenanceLoop(ctx.Err(), false)
		return ctx.Err()
	}
}

// Snapshot 业务作用：观察原维护owner真实责任及完整确认的饱和计数，不从轮次或持久回执推断业务成功。
// 参数说明: 无。
// 返回：独立标量，Stopped和Unsettled同时反映子阶段在低层日志之前已经发布的保护；空句柄拒绝。
func (l *MaintenanceLoop) Snapshot() (MaintenanceLoopStatus, error) {
	if l == nil || l.state == nil {
		return MaintenanceLoopStatus{}, ErrMaintenanceLoop
	}
	s := l.state
	s.mu.Lock()
	defer s.mu.Unlock()
	s.schedule.mu.Lock()
	s.recovery.mu.Lock()
	defer s.schedule.mu.Unlock()
	defer s.recovery.mu.Unlock()
	return MaintenanceLoopStatus{
		Started:          s.started,
		Active:           s.active,
		Stopped:          s.admission.closed() || s.stopped || s.schedule.stopped || s.recovery.stopped,
		Unsettled:        s.unsettled || s.schedule.unsettled || s.recovery.unsettled,
		Calling:          s.calling,
		Shards:           len(s.shards),
		SourceBusyRounds: s.busyRounds,
		Attempts:         s.attempts,
		Cycles:           s.cycles,
		Created:          s.created,
		Adopted:          s.adopted,
		Promoted:         s.promoted,
		Recovered:        s.recovered,
	}, nil
}

// String 业务作用：默认格式化不展开声明、分片、消息或未知发布材料。
// 参数说明: 无。
// 返回：固定维护循环类别，不触发读取或发布。
func (l MaintenanceLoop) String() string {
	return "job.MaintenanceLoop"
}

// GoString 业务作用：详细格式化继续保持维护资源私有。
// 参数说明: 无。
// 返回：固定类别摘要，当前计数须显式调用Snapshot。
func (l MaintenanceLoop) GoString() string {
	return l.String()
}

// LogValue 业务作用：结构日志不隐式展开维护owner的声明与原持久坐标。
// 参数说明: 无。
// 返回：固定类别属性，不提供任何持久或本地执行权。
func (l MaintenanceLoop) LogValue() slog.Value {
	return slog.StringValue(l.String())
}
