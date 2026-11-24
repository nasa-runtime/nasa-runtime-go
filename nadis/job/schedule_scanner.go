package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

const (
	MaxScheduleScannerDefinitions = 256
	MaxScheduleScannerRounds      = 64
	MaxScheduleRoundItems         = 4096
)

var (
	ErrScheduleScanner          = errors.New("nadis/job: schedule scanner declaration rejected")
	ErrScheduleScannerBusy      = errors.New("nadis/job: schedule scanner round still active")
	ErrScheduleScannerStopped   = errors.New("nadis/job: schedule scanner admission closed")
	ErrScheduleRoundLimit       = errors.New("nadis/job: schedule round item budget exceeded")
	ErrScheduleScannerRejected  = errors.New("nadis/job: schedule scanner persistent contract refused")
	ErrScheduleScannerUnknown   = errors.New("nadis/job: schedule scanner round outcome unknown")
	ErrScheduleScannerUnsettled = errors.New("nadis/job: schedule scanner publication requires reconciliation")
)

var scheduleScannerSequence atomic.Uint64

type ScheduleScanner struct {
	state *scheduleScannerState
}

type ScheduleScannerStatus struct {
	Accepting   bool
	Active      bool
	Unsettled   bool
	Definitions int
}

type ScheduleFireCount struct {
	Code  DueFireCode
	Count int
}

type ScheduleScanDescription struct {
	Rounds            int
	Candidates        int
	Ignored           int
	Submitted         int
	Created           int
	Adopted           int
	Skipped           int
	ScheduleLagMillis int64
	NamespacePaused   bool
	RecomputePending  bool
	Uncertain         bool
	Results           []ScheduleFireCount
}

type ScheduleScanResult struct {
	description ScheduleScanDescription
	valid       bool
	hint        scheduleScanHint
}

type scheduleScanHint struct {
	now     int64
	next    int64
	hasNext bool
}

type scheduleScannerState struct {
	admission   *ordinaryAdmission
	mu          sync.Mutex
	profile     *runtimeProfileState
	definitions map[string]*definitionState
	id          uint64
	active      bool
	stopped     bool
	unsettled   bool
	idle        chan struct{}
	events      [9]nalog.EventGate
}

type scheduleScanProgress struct {
	view               ScheduleScanDescription
	counts             [len(dueFireNames)]int
	publicationPending bool
	hint               scheduleScanHint
}

// NewScheduleScanner 业务作用：冻结有限本地定义及完整运行参数，为显式调度轮次建立独立准入与真实退出责任。
// 参数说明：
// - definitions：1至MaxScheduleScannerDefinitions个原私有Keyspace定义，同名拒绝；构造期间不得并发改写，手工或Fanout能力定义只保留本地存在性。
// 返回：尚未访问Redis或启动循环的扫描owner；来源、定义、ScanBatchSize超过256或重算次数超过64整体拒绝。不需要Handler或节点身份，不取得分片领导权。
func (p *RuntimeProfile) NewScheduleScanner(definitions []*Definition) (*ScheduleScanner, error) {
	return p.newScheduleScanner(definitions, false)
}

// newScheduleScanner 业务作用：冻结调度轮次的来源和声明，受管节点可将较大读取量拆成多个同槽发布批次。
// 参数说明：
// - definitions：当前私有布局冻结的任务定义。
// - managed：当前扫描器由节点维护循环驱动，使用独立的读取和原子发布上限。
// 返回：合法时交付未运行的扫描器，定义或重算预算不符时拒绝且不访问 Redis。
func (p *RuntimeProfile) newScheduleScanner(definitions []*Definition, managed bool) (*ScheduleScanner, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	config := p.state.description.Config
	if len(definitions) == 0 || len(definitions) > MaxScheduleScannerDefinitions || config.NeedRecomputeMaxRetries > MaxScheduleScannerRounds {
		return nil, ErrScheduleScanner
	}
	if !managed && config.ScanBatchSize > MaxDueBatchItems {
		return nil, ErrScheduleScanner
	}
	s := &scheduleScannerState{
		profile:     p.state,
		definitions: make(map[string]*definitionState, len(definitions)),
		id:          scheduleScannerSequence.Add(1),
		idle:        make(chan struct{}),
	}
	for _, definition := range definitions {
		if !p.state.scannableDefinition(definition) {
			return nil, ErrScheduleScanner
		}
		name := definition.state.description.Name
		if _, exists := s.definitions[name]; exists {
			return nil, ErrScheduleScanner
		}
		s.definitions[name] = definition.state
	}
	close(s.idle)
	return &ScheduleScanner{state: s}, nil
}

// scannableDefinition 业务作用：只核对本地定义来源与持久数值边界，冻结计划时不伪造尚未读取的Cron锚点或首次调度时刻。
// 参数说明：
// - definition：由原Keyspace构造的不可变定义，真实score留待扫描后由PlanDue和CAS重新核对。
// 返回：来源与共享精确整数域成立时为真；空、异源或超界拒绝，不调用Redis或推断持久状态。
func (s *runtimeProfileState) scannableDefinition(definition *Definition) bool {
	if definition == nil || definition.state == nil || definition.state.source != s.layout.keyspace {
		return false
	}
	d := &definition.state.description
	for _, value := range []int64{
		d.IntervalMillis,
		d.TimeoutMillis,
		d.RetryDelayMillis,
		d.ContractRevision,
		d.FanoutReceiptTimeoutMillis,
		d.DefinitionRevision,
	} {
		if value < 0 || value > MaxPersistentInteger {
			return false
		}
	}
	return true
}

// ScanOnce 业务作用：在原分片串行执行有限读取、整轮计划与同槽分批CAS，只对明确NEED_RECOMPUTE重新读取和计算。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的整次预算，包含所有轮次、真实调用及最终日志。
// - shard：原冻结布局内的明确调度分片，不从外部名称改选。
// 返回：保留此前完整确认的批次计数及错误，未知批次不提供局部计数。未知发布先关闭准入并保留Unsettled；等待取消不抹去真实I/O或日志责任，不自动重放命令或启动后台循环。
func (c *ScheduleScanner) ScanOnce(ctx context.Context, shard uint32) (result *ScheduleScanResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrScheduleScanner
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := c.state
	if _, routeErr := (&Keyspace{state: s.profile.layout.keyspace}).Shard(shard); routeErr != nil {
		return nil, ErrScheduleScanner
	}
	s.mu.Lock()
	if s.stopped || s.admission.closed() {
		s.mu.Unlock()
		s.observeScheduleScanner(nil, ErrScheduleScannerStopped)
		return nil, ErrScheduleScannerStopped
	}
	if s.active {
		s.mu.Unlock()
		s.observeScheduleScanner(nil, ErrScheduleScannerBusy)
		return nil, ErrScheduleScannerBusy
	}
	// 整轮容量在读取前保留，低层分别承担来源额度，避免嵌套借用同一来源导致自等待。
	s.active = true
	s.idle = make(chan struct{})
	s.mu.Unlock()
	defer s.endScheduleScan()
	progress := &scheduleScanProgress{}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrScheduleScannerUnknown
			// 非正常退出不能继续受理新轮次；已进入发布调用时保留可能未交付的持久事实。
			s.mu.Lock()
			s.admission.close()
			s.stopped = true
			s.mu.Unlock()
		}
		if progress.publicationPending {
			// 撤销准入必须先于任何日志，未知批次不能被下一轮读取或命令自动重放。
			s.mu.Lock()
			s.admission.close()
			s.stopped, s.unsettled = true, true
			s.mu.Unlock()
			progress.view.Uncertain = true
		}
		result = progress.result()
		s.observeScheduleScanner(result, err)
	}()
	s.recoverScheduleScanner(5)
	err = s.scanScheduleRounds(ctx, shard, progress)
	completed = true
	return result, err
}

// endScheduleScan 业务作用：仅在完整调用和终态日志真实返回后释放整轮责任，使停止后的Wait无法提前成功。
// 参数说明: 无。
// 返回：关闭本轮idle通知；不清除未知发布或重新开放准入。
func (s *scheduleScannerState) endScheduleScan() {
	s.mu.Lock()
	s.active = false
	close(s.idle)
	s.mu.Unlock()
}

// scheduleAdmission 业务作用：在每次新计算或提交前复验本owner准入，停止期间不再开始后续批次。
// 参数说明: 无。
// 返回：准入已关闭时固定拒绝；检查不能取消已经受理的真实低层调用。
func (s *scheduleScannerState) scheduleAdmission() error {
	s.mu.Lock()
	stopped := s.stopped || s.admission.closed()
	s.mu.Unlock()
	if stopped {
		return ErrScheduleScannerStopped
	}
	return nil
}

// StopAdmission 业务作用：立即关闭后续扫描、计算及批次准入，保留当前已经受理的真实责任。
// 参数说明: 无。
// 返回：幂等关闭成功；不取消宿主ctx、不等待I/O、不清除Unsettled或关闭借用来源。
func (c *ScheduleScanner) StopAdmission() error {
	if c == nil || c.state == nil {
		return ErrScheduleScanner
	}
	s := c.state
	s.mu.Lock()
	changed := !s.stopped
	s.admission.close()
	s.stopped = true
	s.mu.Unlock()
	if changed {
		jobLogger.Info("RedisJob schedule scanner admission stopped", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "scanner_id", s.id, "operation", "schedule_round")
	}
	return nil
}

// Wait 业务作用：等待整轮计算、所有低层调用及最终日志真实退出，单独交付仍需核对的未知发布。
// 参数说明：
// - ctx：仅限制本次等待，可无deadline；取消不释放当前扫描责任。
// 返回：真实idle且无未知事实时成功；未排干返回ctx错误，已排干但仍有未知事实返回ErrScheduleScannerUnsettled。未关闭准入时不阻止此后受理新轮次，不重新开放准入。
func (c *ScheduleScanner) Wait(ctx context.Context) error {
	if c == nil || c.state == nil {
		return ErrScheduleScanner
	}
	if ctx == nil {
		return ErrLayoutContext
	}
	s := c.state
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	select {
	case <-idle:
		s.mu.Lock()
		unsettled := s.unsettled
		s.mu.Unlock()
		if unsettled {
			return ErrScheduleScannerUnsettled
		}
		s.recoverScheduleScanner(7)
		return nil
	case <-ctx.Done():
		s.observeScheduleScanner(nil, ctx.Err())
		return ctx.Err()
	}
}

// Snapshot 业务作用：观察本owner准入、真实轮次责任和未知发布，避免把取消或停止误判为已经排干。
// 参数说明: 无。
// 返回：固定独立状态；空句柄拒绝，不扫描远端或授予执行权。
func (c *ScheduleScanner) Snapshot() (ScheduleScannerStatus, error) {
	if c == nil || c.state == nil {
		return ScheduleScannerStatus{}, ErrScheduleScanner
	}
	s := c.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return ScheduleScannerStatus{
		Accepting:   !s.stopped && !s.admission.closed(),
		Active:      s.active,
		Unsettled:   s.unsettled,
		Definitions: len(s.definitions),
	}, nil
}

// Description 业务作用：显式交付仅含完整确认批次的独立计数，未知批次不能因局部可解释回复进入统计。
// 参数说明: 无。
// 返回：计数及独立封闭结果切片；空句柄拒绝，不将计数解释为Handler完成或当前持久授权。
func (r *ScheduleScanResult) Description() (ScheduleScanDescription, error) {
	if r == nil || !r.valid {
		return ScheduleScanDescription{}, ErrScheduleScanner
	}
	view := r.description
	view.Results = append([]ScheduleFireCount(nil), view.Results...)
	return view, nil
}

// result 业务作用：冻结本轮已确认计数与封闭回执分布，使后续内部推进不能改变已交付观察。
// 参数说明: 无。
// 返回：独立结果；未确认发布只设置Uncertain，不推断其局部项的状态。
func (p *scheduleScanProgress) result() *ScheduleScanResult {
	view := p.view
	for i, count := range p.counts {
		if count > 0 {
			view.Results = append(view.Results, ScheduleFireCount{
				Code:  DueFireCode(i + 1),
				Count: count,
			})
		}
	}
	return &ScheduleScanResult{
		description: view,
		valid:       true,
		hint:        p.hint,
	}
}

// String 业务作用：默认展示不隐式展开调度轮次和持久回执。
// 参数说明: 无。
// 返回：固定结果类别。
func (r ScheduleScanResult) String() string {
	return "job.ScheduleScanResult"
}

// GoString 业务作用：详细格式化保持扫描结果不透明。
// 参数说明: 无。
// 返回：固定结果摘要，不触发扫描。
func (r ScheduleScanResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开调度计数或回执材料。
// 参数说明: 无。
// 返回：固定字符串类别，不改变准入。
func (r ScheduleScanResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
