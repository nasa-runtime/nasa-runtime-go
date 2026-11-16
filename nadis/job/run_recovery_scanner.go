package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

const MaxRunRecoveryScannerDeclarations = 256

var (
	ErrRunRecoveryScanner          = errors.New("nadis/job: run recovery scanner declaration rejected")
	ErrRunRecoveryScannerBusy      = errors.New("nadis/job: run recovery scan still active")
	ErrRunRecoveryScannerStopped   = errors.New("nadis/job: run recovery scanner admission closed")
	ErrRunRecoveryScannerRejected  = errors.New("nadis/job: run recovery scan protected")
	ErrRunRecoveryScannerUnknown   = errors.New("nadis/job: run recovery scan exited unexpectedly")
	ErrRunRecoveryScannerUnsettled = errors.New("nadis/job: run recovery scan requires reconciliation")
)

var runRecoveryScannerSequence atomic.Uint64

type RunRecoveryScanner struct {
	state *runRecoveryScannerState
}

type RunRecoveryScannerStatus struct {
	Accepting bool
	Active    bool
	Unsettled bool
}

type RunRecoveryCount struct {
	Code  RunRecoverCode
	Count uint32
}

type RunRecoveryScanDescription struct {
	Shard      uint32
	Candidates int
	Inspected  int
	Ignored    int
	Confirmed  int
	Recovered  int
	Stale      int
	NotDue     int
	Rejected   int
	RedisNow   int64
	HasNext    bool
	NextDueAt  int64
	Counts     []RunRecoveryCount
}

type RunRecoveryScanResult struct {
	valid       bool
	description RunRecoveryScanDescription
}

type runRecoveryScannerState struct {
	admission    *ordinaryAdmission
	profile      *runtimeProfileState
	declarations map[string]*executorDeclarationState
	mu           sync.Mutex
	id           uint64
	active       bool
	stopped      bool
	unsettled    bool
	idle         chan struct{}
	events       [8]nalog.EventGate
}

type runRecoveryProgress struct {
	view               RunRecoveryScanDescription
	counts             [9]uint32
	publicationPending bool
}

// NewRunRecoveryScanner 业务作用：冻结有限普通恢复声明，连接到期索引观察与原持久恢复，不把声明身份当作旧owner或执行许可。
// 参数说明：
// - declarations：1至MaxRunRecoveryScannerDeclarations个本profile原普通声明，同名拒绝；构造期间不得并发改写wrapper。
// 返回：未扫描且不启动后台任务的owner；来源、完整配置、角色或数量不成立整体拒绝，不登记节点或产生虚构Run意图。
func (p *RuntimeProfile) NewRunRecoveryScanner(declarations []*ExecutorDeclaration) (*RunRecoveryScanner, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if len(declarations) == 0 || len(declarations) > MaxRunRecoveryScannerDeclarations {
		return nil, ErrRunRecoveryScanner
	}
	values := make(map[string]*executorDeclarationState, len(declarations))
	for _, declaration := range declarations {
		if declaration == nil || declaration.state == nil {
			return nil, ErrRunRecoveryScanner
		}
		d := declaration.state
		if d.keyspace != p.state.layout.keyspace || d.config != p.state.description.Config || d.description.FanoutCapable || d.definition.description.Trigger == TriggerFanoutOnly {
			return nil, ErrRunRecoveryScanner
		}
		name := d.definition.description.Name
		if _, exists := values[name]; exists {
			return nil, ErrRunRecoveryScanner
		}
		values[name] = d
	}
	idle := make(chan struct{})
	close(idle)
	return &RunRecoveryScanner{state: &runRecoveryScannerState{
		profile:      p.state,
		declarations: values,
		id:           runRecoveryScannerSequence.Add(1),
		idle:         idle,
	}}, nil
}

// ScanOnce 业务作用：在原分片有界观察到期租约并顺序提交普通恢复，保留前序完整结果及未知恢复责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的整轮总预算，不为每个候选重置。
// - shard：原明确调度分片，不搜索其它分片。
// - limit：1至MaxRunDueScanItems个原到期候选，不静默扩张或自动翻页。
// 返回：已受理轮次的独立计数及固定错误；STALE和NOT_DUE正常交付，保护拒绝或Unknown关闭新准入，Unknown另附ErrRunRecoveryScannerUnsettled，不自动重发或启动Handler。
func (c *RunRecoveryScanner) ScanOnce(ctx context.Context, shard, limit uint32) (result *RunRecoveryScanResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrRunRecoveryScanner
	}
	s := c.state
	if limit == 0 || limit > MaxRunDueScanItems || shard >= s.profile.layout.keyspace.config.ShardCount {
		return nil, ErrRunRecoveryScanner
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.stopped || s.admission.closed() {
		s.mu.Unlock()
		s.observeRecoveryScan(nil, ErrRunRecoveryScannerStopped)
		return nil, ErrRunRecoveryScannerStopped
	}
	if s.active {
		s.mu.Unlock()
		s.observeRecoveryScan(nil, ErrRunRecoveryScannerBusy)
		return nil, ErrRunRecoveryScannerBusy
	}
	s.active = true
	s.idle = make(chan struct{})
	s.mu.Unlock()
	defer s.endRecoveryScan()
	progress := &runRecoveryProgress{view: RunRecoveryScanDescription{Shard: shard}}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrRunRecoveryScannerUnknown
			s.mu.Lock()
			// 异常发生在恢复调用范围内时可能已有撤权副作用，先关闭准入并保留未解决事实再记录日志。
			s.admission.close()
			s.stopped = true
			if progress.publicationPending {
				s.unsettled = true
			}
			s.mu.Unlock()
		}
		s.mu.Lock()
		pending := s.unsettled
		s.mu.Unlock()
		if pending {
			err = errors.Join(err, ErrRunRecoveryScannerUnsettled)
		}
		result = progress.result()
		if err == nil {
			s.recoverRecoveryScan(0)
		}
		s.observeRecoveryScan(result, err)
	}()
	s.recoverRecoveryScan(1)
	err = s.scanRunRecovery(ctx, shard, limit, progress)
	completed = true
	return nil, err
}

// endRecoveryScan 业务作用：真实读取、恢复和最终日志均退出后发布idle，不因等待取消提前交还轮次。
// 参数说明: 无。
// 返回：解除本轮active，保留已关闭准入及未知恢复账本。
func (s *runRecoveryScannerState) endRecoveryScan() {
	s.mu.Lock()
	s.active = false
	close(s.idle)
	s.mu.Unlock()
}

// recoveryScanAdmission 业务作用：在下一次读取或恢复之前复验本owner准入，避免停止后继续推进后续候选。
// 参数说明: 无。
// 返回：开放时nil，永久停止为固定错误；不取消已经受理的真实命令。
func (s *runRecoveryScannerState) recoveryScanAdmission() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.admission.closed() {
		return ErrRunRecoveryScannerStopped
	}
	return nil
}

// StopAdmission 业务作用：先永久关闭新扫描及后续候选，再输出停止事件，已受理恢复仍保留真实责任。
// 参数说明: 无。
// 返回：幂等停止成功；不撤销任何当前Handler、不清除未知、不关闭借用来源。
func (c *RunRecoveryScanner) StopAdmission() error {
	if c == nil || c.state == nil {
		return ErrRunRecoveryScanner
	}
	s := c.state
	s.mu.Lock()
	changed := !s.stopped
	s.admission.close()
	s.stopped = true
	s.mu.Unlock()
	if changed {
		jobLogger.Info("RedisJob recovery scan admission stopped", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "scanner_id", s.id, "operation", "run_recovery_scan")
	}
	return nil
}

// Wait 业务作用：等待当前轮次所有真实读取、恢复和日志排干，不以取消清除可能已经撤权的未知责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的本次等待，停止后才能建立完整关闭边界。
// 返回：真实idle且无未决为nil，等待失效保留active并返回ErrLayoutContext，idle仍未决返回ErrRunRecoveryScannerUnsettled。
func (c *RunRecoveryScanner) Wait(ctx context.Context) error {
	if c == nil || c.state == nil {
		return ErrRunRecoveryScanner
	}
	s := c.state
	if err := layoutCallContext(ctx); err != nil {
		s.observeRecoveryScan(nil, err)
		return err
	}
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	select {
	case <-idle:
	case <-ctx.Done():
		s.observeRecoveryScan(nil, ErrLayoutContext)
		return ErrLayoutContext
	}
	s.mu.Lock()
	pending := s.unsettled
	s.mu.Unlock()
	if pending {
		return ErrRunRecoveryScannerUnsettled
	}
	s.recoverRecoveryScan(6)
	return nil
}

// Snapshot 业务作用：观察本owner新准入、真实轮次与未解决恢复状态，不由索引或回执推断执行许可。
// 参数说明: 无。
// 返回：独立标量快照；空句柄拒绝，不展开声明、Run、owner或token。
func (c *RunRecoveryScanner) Snapshot() (RunRecoveryScannerStatus, error) {
	if c == nil || c.state == nil {
		return RunRecoveryScannerStatus{}, ErrRunRecoveryScanner
	}
	s := c.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return RunRecoveryScannerStatus{
		Accepting: !s.stopped && !s.admission.closed(),
		Active:    s.active,
		Unsettled: s.unsettled,
	}, nil
}

// Description 业务作用：显式交付本轮完整计数及原索引观察，避免外部改写共享结果或获取原消息材料。
// 参数说明: 无。
// 返回：独立计数列表和标量；空结果拒绝，HasNext及NextDueAt仅代表初始索引快照，不证明轮次结束时仍有同一候选。
func (r *RunRecoveryScanResult) Description() (RunRecoveryScanDescription, error) {
	if r == nil || !r.valid {
		return RunRecoveryScanDescription{}, ErrRunRecoveryScanner
	}
	view := r.description
	view.Counts = append([]RunRecoveryCount(nil), view.Counts...)
	return view, nil
}

// result 业务作用：只发布完整已确认的原恢复回执计数，Unknown不混入Recovered或任何已知结果。
// 参数说明: 无。
// 返回：本轮独立结果；不持有原Run投影、载荷、命令或未决坐标集合。
func (p *runRecoveryProgress) result() *RunRecoveryScanResult {
	view := p.view
	for index, count := range p.counts {
		if count != 0 {
			view.Counts = append(view.Counts, RunRecoveryCount{
				Code:  RunRecoverCode(index + 1),
				Count: count,
			})
		}
	}
	return &RunRecoveryScanResult{
		valid:       true,
		description: view,
	}
}

// String 业务作用：默认格式化不展开本轮声明、消息或恢复材料。
// 参数说明: 无。
// 返回：固定结果类别，不提供执行权。
func (r RunRecoveryScanResult) String() string {
	return "job.RunRecoveryScanResult"
}

// GoString 业务作用：详细格式化继续保持恢复轮次内容私有。
// 参数说明: 无。
// 返回：固定类别摘要，计数须显式调用Description。
func (r RunRecoveryScanResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开原恢复结果或业务材料。
// 参数说明: 无。
// 返回：固定类别属性，不触发读取或恢复。
func (r RunRecoveryScanResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
