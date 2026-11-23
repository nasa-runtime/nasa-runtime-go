package job

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"

	"nasa/nalog"
)

var ErrRuntimeProfile = errors.New("nadis/job: runtime profile rejected")

var (
	ErrRuntimeProfileMismatch = errors.New("nadis/job: runtime parameter marker mismatch")
	ErrRuntimeProfileUnknown  = errors.New("nadis/job: runtime parameter confirmation unknown")
)

type RuntimeProfile struct {
	state *runtimeProfileState
}

type RuntimeProfileDescription struct {
	Layout      LayoutDescription
	Config      RuntimeConfig
	Fingerprint string
}

type runtimeProfileState struct {
	layout                       *layoutState
	description                  RuntimeProfileDescription
	marker                       string
	unknown                      nalog.EventGate
	mismatch                     nalog.EventGate
	busy                         nalog.EventGate
	probe                        [3]nalog.EventGate
	probeBusy                    nalog.EventGate
	manualFire                   [7]nalog.EventGate
	manualBusy                   nalog.EventGate
	dueFire                      [9]nalog.EventGate
	dueBusy                      nalog.EventGate
	duePlan                      [3]nalog.EventGate
	planBusy                     nalog.EventGate
	batchFire                    [9]nalog.EventGate
	batchBusy                    nalog.EventGate
	snapshotFailures             [7]nalog.EventGate
	snapshotBusy                 nalog.EventGate
	gcFailures                   [6]nalog.EventGate
	gcBusy                       nalog.EventGate
	parallelStart                [24]nalog.EventGate
	parallelStartBusy            nalog.EventGate
	serialStart                  [24]nalog.EventGate
	serialStartBusy              nalog.EventGate
	runRenew                     [11]nalog.EventGate
	runRenewBusy                 nalog.EventGate
	fanoutRootPrepare            [15]nalog.EventGate
	fanoutRootPrepareBusy        nalog.EventGate
	fanoutBegin                  [32]nalog.EventGate
	fanoutReentry                [32]nalog.EventGate
	fanoutPhysicalReentry        [32]nalog.EventGate
	fanoutCreatingReentry        [32]nalog.EventGate
	fanoutAddShards              [32]nalog.EventGate
	fanoutCommit                 [32]nalog.EventGate
	fanoutRootWaiting            [64]nalog.EventGate
	fanoutRootWatch              [4]nalog.EventGate
	fanoutRootFinish             [4]nalog.EventGate
	fanoutRootReconcile          [4]nalog.EventGate
	fanoutCleanup                [4]nalog.EventGate
	fanoutRecovery               [4]nalog.EventGate
	fanoutDelivery               [32]nalog.EventGate
	fanoutDeliveryProofRead      [8]nalog.EventGate
	fanoutAcceptRoot             [24]nalog.EventGate
	fanoutAcceptTarget           [16]nalog.EventGate
	fanoutCancel                 [32]nalog.EventGate
	fanoutAbsentCreationCancel   [48]nalog.EventGate
	fanoutAbsentCreationFinalize [32]nalog.EventGate
	fanoutCancelBatchRead        [16]nalog.EventGate
	fanoutCancelApply            [32]nalog.EventGate
	fanoutCancelFinalizationRead [20]nalog.EventGate
	fanoutCancelFinalize         [32]nalog.EventGate
	fanoutRootCancel             [48]nalog.EventGate
	fanoutCreatingCancelRoot     [48]nalog.EventGate
	fanoutAbsentCancelRoot       [48]nalog.EventGate
	fanoutReconcileRead          [20]nalog.EventGate
	fanoutAbsentReconcile        [64]nalog.EventGate
	fanoutCreatingReconcile      [64]nalog.EventGate
	fanoutPhysicalReconcile      [64]nalog.EventGate
	fanoutCleanupRead            [24]nalog.EventGate
	fanoutAbsentCleanup          [24]nalog.EventGate
	fanoutPhysicalCleanup        [24]nalog.EventGate
	fanoutCreatingCleanup        [24]nalog.EventGate
	fanoutCreatingPublication    [19]nalog.EventGate
	fanoutCreatingCancel         [32]nalog.EventGate
	fanoutCreatingFinalization   [20]nalog.EventGate
	fanoutCreatingFinalize       [32]nalog.EventGate
	runFinish                    [11]nalog.EventGate
	runFinishBusy                nalog.EventGate
	runRecover                   [11]nalog.EventGate
	runRecoverBusy               nalog.EventGate
	executionRead                [14]nalog.EventGate
	runDefer                     [9]nalog.EventGate
	runDeferBusy                 nalog.EventGate
	visiblePromotion             [4]nalog.EventGate
	visibleBusy                  nalog.EventGate
	runCancel                    [9]nalog.EventGate
	runCancelBusy                nalog.EventGate
	markedReap                   [4]nalog.EventGate
	markedReapBusy               nalog.EventGate
	maintenanceMu                sync.Mutex
	maintenanceLoop              *maintenanceLoopState
	ordinaryNode                 *ordinaryNodeState
	runtimeNode                  *runtimeNodeState
	fanoutSubscription           *fanoutSubscriptionState
	fanoutSubscriptionGeneration uint64
}

// NewRuntimeProfile 业务作用：从原Layout冻结运行参数声明，完整复验安全关系后生成与Rust companion相同顺序的35字段指纹。
// 参数说明：
// - config：显式完整的容量、租约、可见性、保留及Fanout配置，不覆盖原来源、布局、协议、消费组或Pub/Sub模式。
// 返回：只保存冻结声明的私有绑定；非法输入整体拒绝且无Redis操作，不建立Worker、执行资格、租约或后台责任。
func (l *Layout) NewRuntimeProfile(config RuntimeConfig) (*RuntimeProfile, error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	state := l.state
	keys, err := (&Keyspace{
		state: state.keyspace,
	}).Registry()
	if err != nil {
		return nil, ErrRuntimeProfile
	}
	overflow, _ := config.SerialOverflowPolicy.WireName()
	pubsub, _ := state.description.PubSubMode.WireName()
	number := func(value int64) string {
		return strconv.FormatInt(value, 10)
	}
	fields := []string{
		number(int64(state.description.ProtocolVersion)),
		number(config.LeaseMillis),
		number(config.VisibilityTimeoutMillis),
		number(config.MaxRunDurationMillis),
		number(int64(config.MaxResultSummaryBytes)),
		number(int64(config.MaxDispatchAttempts)),
		number(int64(config.MaxSerialBacklog)),
		overflow,
		number(config.RunRetentionMillis),
		number(config.CompletionRetentionMillis),
		number(config.CompletionMaxLen),
		number(int64(config.CompletionTrimBatchSize)),
		number(config.TombstoneRetentionMillis),
		number(int64(config.MaxParameterBytes)),
		number(int64(config.MaxCatchUpRuns)),
		number(config.MaxCatchUpWindowMillis),
		number(config.ExecutorExpireMillis),
		number(config.RegistryGCGraceMillis),
		number(int64(config.ReadyMaxWakeups)),
		number(config.FanoutCapacityWaitMillis),
		number(int64(config.FanoutMaxAssignments)),
		number(int64(config.NodeUnreadyEvidenceCount)),
		number(int64(config.FanoutMaxMembers)),
		number(int64(config.FanoutDeliveryBatchSize)),
		number(config.FanoutCreateTimeoutMillis),
		number(config.FanoutMaxWaitMillis),
		number(config.FanoutRetentionMillis),
		number(int64(config.FanoutCleanupBatchSize)),
		number(int64(config.FanoutMaxTotalParameterBytes)),
		"false",
		state.description.DispatchGroup,
		pubsub,
		state.source.qualifier,
		CronSemanticsID,
		CronTZDBVersion,
	}
	return &RuntimeProfile{
		state: &runtimeProfileState{
			layout: state,
			marker: keys.RuntimeLayout,
			description: RuntimeProfileDescription{
				Layout:      state.description,
				Config:      config,
				Fingerprint: strings.Join(fields, "|"),
			},
		},
	}, nil
}

// Confirm 业务作用：显式确认基础布局与Rust companion运行参数marker，使后续接线可以拒绝共享状态参数不一致。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的调用，来源额度持续保留到真实命令、解释与日志退出。
// 返回：两个marker分别确认且companion完整OK时nil；不一致或Unknown固定拒绝。两步不是全局事务，未知时可能已建立marker；不提供命令能力探测、节点资格、执行权或参数已由运行循环执行的证明。
func (p *RuntimeProfile) Confirm(ctx context.Context) (err error) {
	if p == nil || p.state == nil {
		return ErrRuntimeProfile
	}
	state := p.state
	layout := &Layout{
		state: state.layout,
	}
	// 基础身份必须先成立，不能绕过source、namespace与持久分片布局直接确认companion。
	if err := layout.Confirm(ctx); err != nil {
		return err
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	select {
	case state.layout.source.slots <- struct{}{}:
	default:
		if decision := state.busy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob runtime parameter capacity refused",
				"source_id", state.layout.source.id,
				"layout_id", state.layout.id,
				"operation", "runtime_layout_confirm",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return ErrSourceBusy
	}
	// 等待取消不能释放仍在执行的比较或创建责任，容量也覆盖回执解析与终态日志。
	defer func() {
		<-state.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrRuntimeProfileUnknown
		}
		state.observe(err)
	}()
	if decision := state.busy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob runtime parameter capacity recovered",
			"source_id", state.layout.source.id,
			"layout_id", state.layout.id,
			"operation", "runtime_layout_confirm",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 使用共同的单key SETNX/比较脚本，且仅一次EVAL；不缓存成功，不用marker授予工作路由。
	raw, commandErr := state.layout.source.client.Eval(ctx, confirmLayoutScript, []string{state.marker}, state.description.Fingerprint).Result()
	if commandErr != nil {
		err = ErrRuntimeProfileUnknown
	} else {
		err = parseRuntimeProfileReply(raw)
	}
	completed = true
	return err
}

// parseRuntimeProfileReply 业务作用：只接受companion完整确认或有界冲突材料，未知回复不能形成参数已生效的证明。
// 参数说明：
// - raw：真实脚本回复，不执行其中任意对象方法。
// 返回：完整OK为nil，完整有界MISMATCH固定拒绝，其余形状、类别或预算异常为Unknown，不交付既有指纹。
func parseRuntimeProfileReply(raw any) error {
	values, ok := raw.([]any)
	if !ok || len(values) == 0 || len(values) > 2 {
		return ErrRuntimeProfileUnknown
	}
	name, ok := values[0].(string)
	if !ok {
		return ErrRuntimeProfileUnknown
	}
	if len(values) == 1 && name == "OK" {
		return nil
	}
	if len(values) == 2 && name == "MISMATCH" {
		text, ok := values[1].(string)
		if ok && len(text) <= 2048 {
			return ErrRuntimeProfileMismatch
		}
	}
	return ErrRuntimeProfileUnknown
}

// observe 业务作用：记录运行参数比较的完整结局与有限回执恢复，不将声明确认包装成节点已就绪或旧未知写入已撤销。
// 参数说明：
// - err：固定成功、冲突或Unknown，不输出指纹、来源文本或任意底层错误。
// 返回：锁外有界组件日志，成功仅说明当前marker回执可解释，不启动任何运行责任。
func (s *runtimeProfileState) observe(err error) {
	if err != nil {
		gate, reason := &s.unknown, "unknown"
		if err == ErrRuntimeProfileMismatch {
			gate, reason = &s.mismatch, "runtime_mismatch"
		}
		if decision := gate.Failure(); decision.Emit {
			jobLogger.Error(
				"RedisJob runtime parameter confirmation refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "runtime_layout_confirm",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for _, gate := range []*nalog.EventGate{&s.unknown, &s.mismatch} {
		if decision := gate.Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob runtime parameter receipt recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "runtime_layout_confirm",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob runtime parameters confirmed",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "runtime_layout_confirm",
	)
}

// Description 业务作用：交付独立运行参数事实与35字段指纹，供宿主显式核对绑定，不将确认范围扩成节点能力证明。
// 参数说明: 无。
// 返回：完整标量描述；零句柄拒绝，无客户端或可变配置引用。
func (p *RuntimeProfile) Description() (RuntimeProfileDescription, error) {
	if p == nil || p.state == nil {
		return RuntimeProfileDescription{}, ErrRuntimeProfile
	}
	return p.state.description, nil
}

// String 业务作用：默认格式化隔离来源、布局和完整运行参数指纹。
// 参数说明: 无。
// 返回：固定类型摘要，不交付任何绑定字段。
func (p *RuntimeProfile) String() string {
	return "RedisJobRuntimeProfile"
}

// GoString 业务作用：详细格式化时保持运行参数与来源材料的默认隔离。
// 参数说明: 无。
// 返回：固定类型摘要，不展开私有状态。
func (p *RuntimeProfile) GoString() string {
	return "RedisJobRuntimeProfile"
}

// LogValue 业务作用：防止结构日志隐式交付完整运行参数或来源指纹。
// 参数说明: 无。
// 返回：固定类型日志值，显式观察须由调用方读取Description。
func (p *RuntimeProfile) LogValue() slog.Value {
	return slog.StringValue("RedisJobRuntimeProfile")
}
