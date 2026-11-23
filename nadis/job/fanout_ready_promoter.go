package job

import (
	"context"
	"errors"
	"sort"
	"sync"

	"nasa/nalog"
)

var (
	ErrFanoutReadyPromoter              = errors.New("nadis/job: fanout ready promoter rejected")
	ErrFanoutReadyPromotionClosed       = errors.New("nadis/job: fanout ready promotion admission closed")
	ErrFanoutReadyPromotionVerification = errors.New("nadis/job: fanout ready promotion verification unavailable")
	ErrFanoutReadyPromotionRejected     = errors.New("nadis/job: fanout ready promotion refused")
	ErrFanoutReadyPromotionUnknown      = errors.New("nadis/job: fanout ready promotion outcome unknown")
)

type FanoutReadyPromoter struct {
	state *fanoutReadyPromoterState
}

type fanoutReadyPromoterState struct {
	profile *runtimeProfileState
	mu      sync.Mutex
	stopped bool
	active  int
	idle    chan struct{}
	pending map[string]FanoutReadyPromotionPendingDescription
	events  [20]nalog.EventGate
}

type FanoutReadyPromotionStatus struct {
	Accepting bool
	Active    int
	Unsettled int
}

type FanoutReadyPromotionPendingDescription struct {
	FanoutID            string
	RootRunID           string
	Seq                 int64
	AssignmentEpoch     int64
	TargetNodeIdentity  string
	TargetStartupID     string
	InboxMessageID      string
	ReadyWakeupCount    int32
	StartVisibleAt      int64
	CapacityReopen      bool
	RequestIntentDigest string
}

// NewFanoutReadyPromoter 业务作用：建立显式Ready唤醒执行域，保留原来源与完整运行配置并独立追踪真实调用和未决发布。
// 参数说明: 无。
// 返回：共享同一私有状态的执行域wrapper；空profile拒绝。纯构造不读时钟、访问Redis、登记或启动后台，不承诺不同实例的全局去重。
func (p *RuntimeProfile) NewFanoutReadyPromoter() (*FanoutReadyPromoter, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	idle := make(chan struct{})
	close(idle)
	return &FanoutReadyPromoter{state: &fanoutReadyPromoterState{
		profile: p.state,
		idle:    idle,
	}}, nil
}

// Status 业务作用：观察Ready唤醒域的永久停门、真实控制调用和独立未决数量，不把等待取消当作发布退出。
// 参数说明: 无。
// 返回：同锁独立值副本；空wrapper拒绝，观察不会重开准入或清除原发布责任。
func (r *FanoutReadyPromoter) Status() (FanoutReadyPromotionStatus, error) {
	if r == nil || r.state == nil {
		return FanoutReadyPromotionStatus{}, ErrFanoutReadyPromoter
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return FanoutReadyPromotionStatus{
		Accepting: !s.stopped,
		Active:    s.active,
		Unsettled: len(s.pending),
	}, nil
}

// Pending 业务作用：显式交付未确认Ready发布的有界原目标和消息定位，不让另一阶段成功或元数据注销清账。
// 参数说明: 无。
// 返回：按原FID、seq、assignment及意图排序的独立切片，不含正文或完整请求，不执行采用、补偿或重发；空wrapper拒绝。
func (r *FanoutReadyPromoter) Pending() ([]FanoutReadyPromotionPendingDescription, error) {
	if r == nil || r.state == nil {
		return nil, ErrFanoutReadyPromoter
	}
	s := r.state
	s.mu.Lock()
	values := make([]FanoutReadyPromotionPendingDescription, 0, len(s.pending))
	for _, value := range s.pending {
		values = append(values, value)
	}
	s.mu.Unlock()
	sort.Slice(values, func(i, j int) bool {
		a, b := values[i], values[j]
		if a.FanoutID != b.FanoutID {
			return a.FanoutID < b.FanoutID
		}
		if a.Seq != b.Seq {
			return a.Seq < b.Seq
		}
		if a.AssignmentEpoch != b.AssignmentEpoch {
			return a.AssignmentEpoch < b.AssignmentEpoch
		}
		return a.RequestIntentDigest < b.RequestIntentDigest
	})
	return values, nil
}

// StopAdmission 业务作用：永久停止本Ready唤醒域的新发送授权，并把停止诊断纳入真实排干责任。
// 参数说明: 无。
// 返回：停门成功时nil；空wrapper拒绝，不取消已授权I/O、丢弃迟到事实、清除Pending或关闭借用来源。
func (r *FanoutReadyPromoter) StopAdmission() error {
	if r == nil || r.state == nil {
		return ErrFanoutReadyPromoter
	}
	s := r.state
	s.beginControl()
	defer s.endControl()
	s.mu.Lock()
	changed := !s.stopped
	// 停止先于诊断发布；输出阻塞期间新调用仍只能观察永久关闭，不能授权第二次发送。
	s.stopped = true
	s.mu.Unlock()
	if changed {
		jobLogger.Info("RedisJob fanout ready promotion admission stopped",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
			"operation", "fanout_ready_promotion",
		)
	}
	return nil
}

// Wait 业务作用：等待本域所有调用、拒绝和停止日志真实退出，取消等待不改变底层责任。
// 参数说明：
// - ctx：等待者自己的存活预算；不替换任何发布调用的原预算。
// 返回：观察到Active归零时nil，等待取消返回ctx错误，空wrapper或nil上下文拒绝。宿主应先停止新准入以形成排干边界，Wait本身不关门或清账。
func (r *FanoutReadyPromoter) Wait(ctx context.Context) error {
	if r == nil || r.state == nil {
		return ErrFanoutReadyPromoter
	}
	if ctx == nil {
		return ErrLayoutContext
	}
	s := r.state
	for {
		s.mu.Lock()
		idle, active := s.idle, s.active
		s.mu.Unlock()
		if active == 0 {
			return nil
		}
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// beginControl 业务作用：在可能阻塞的业务或控制诊断之前计入真实责任，避免Wait漏掉仍在退出的调用。
// 参数说明: 无。
// 返回：无；首个实际调用建立本轮排干通知，不授予发送权或持久状态权威。
func (s *fanoutReadyPromoterState) beginControl() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == 0 {
		s.idle = make(chan struct{})
	}
	s.active++
}

// endControl 业务作用：只在原调用全部I/O、解释和诊断真正退出后释放控制责任。
// 参数说明: 无。
// 返回：无；最后一个实际调用发布排干通知，不重开已经关闭的业务准入。
func (s *fanoutReadyPromoterState) endControl() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
	if s.active == 0 {
		close(s.idle)
	}
}

// protectUnknown 业务作用：在任何诊断之前保存可能已变更计数、索引或发布通知的意图，并保护同原工作上下文的共同任务域。
// 参数说明：
// - ctx：已经授权发送的原调用上下文，取消不会移除其中的节点责任标记。
// - intent：原冻结请求的有界控制和动作种类，不保存业务正文或完整观察。
// 返回：无；本域永久停门且独立Pending增加，共同任务账先于日志保留，不采用、重发或清除其它域责任。
func (s *fanoutReadyPromoterState) protectUnknown(ctx context.Context, intent *fanoutReadyPromotionRequestState) {
	d := intent.description
	s.mu.Lock()
	// 唤醒或容量重开可能已经改变实际 Ready，先停门留账再输出，避免信号重发或重复重置容量起点。
	s.stopped = true
	if s.pending == nil {
		s.pending = make(map[string]FanoutReadyPromotionPendingDescription)
	}
	s.pending[d.IntentDigest] = FanoutReadyPromotionPendingDescription{
		FanoutID:            d.FanoutID,
		RootRunID:           d.RootRunID,
		Seq:                 d.Seq,
		AssignmentEpoch:     d.AssignmentEpoch,
		TargetNodeIdentity:  d.TargetNodeIdentity,
		TargetStartupID:     d.TargetStartupID,
		InboxMessageID:      d.InboxMessageID,
		ReadyWakeupCount:    d.ReadyWakeupCount,
		StartVisibleAt:      d.StartVisibleAt,
		CapacityReopen:      intent.reopenCapacity,
		RequestIntentDigest: d.IntentDigest,
	}
	s.mu.Unlock()
	// 若当前调用由受管业务内部发起，发布未决也须先保护其物理责任，不能由上层正常返回掩盖。
	protectFanoutHandlerUnsettled(ctx, true)
	protectOrdinaryUnknown(ctx, ErrFanoutReadyPromotionUnknown)
}
