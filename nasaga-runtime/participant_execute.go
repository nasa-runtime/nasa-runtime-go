package nasaga_runtime

import (
	"context"
	"errors"

	inbox "nasa/nainbox-core"
	outbox "nasa/naoutbox-core"
	"nasa/natelemetry"
	"nasa/natx"
)

var (
	ErrParticipantExecutionConfig      = errors.New("nasaga: invalid participant execution configuration")
	ErrParticipantExecutionContract    = errors.New("nasaga: participant execution contract rejected")
	ErrParticipantExecutionUnavailable = errors.New("nasaga: participant execution unconfirmed")
)

// ParticipantExecutionAdmission 复验当前应用或独立副本持有对应步骤的有效租约。
type ParticipantExecutionAdmission interface {
	// Allows 业务作用：将执行资格绑定到定义版本、摘要和步骤的当前租约。
	// 参数说明：
	// - key：已复验的租户、流程与定义版本。
	// - digest：实例冻结的定义摘要。
	// - step：命令所属步骤。
	// 返回：当前仍可执行时为真，读取不开始业务。
	Allows(key DefinitionKey, digest, step string) bool
}

// ParticipantTransactionalOutbox 是能在原固定 SQL 来源追加结果的持久 Outbox。
type ParticipantTransactionalOutbox interface {
	TransactionalStartOutbox
	// SourceIdentity 业务作用：使参与方在启用前核对原 Outbox 与业务事务的实际来源代次。
	// 参数说明: 无。
	// 返回：原持久写入来源的独立身份。
	SourceIdentity() natx.SourceIdentity
}

// ParticipantExecuteFunc 在步骤门禁与 Inbox 所在的本地事务中同步执行正向业务。
// 返回错误表示此次没有可提交裁决，执行器回滚全部本地写入并保留同一命令的重试责任。
type ParticipantExecuteFunc func(context.Context, ParticipantCommand) (ParticipantResultOutcome, error)

// ParticipantExternalCancelFunc 在原步骤行锁内同步裁决外部取消。命令的 EffectID 用于取消幂等，第三个参数是要取消的正向效果 ID。
type ParticipantExternalCancelFunc func(context.Context, ParticipantCommand, string) (ParticipantResultOutcome, error)

// ParticipantCompensateFunc 在持有原步骤锁的同源事务中执行补偿。命令 EffectID 是外部撤销的稳定幂等身份。
type ParticipantCompensateFunc func(context.Context, ParticipantCommand) (ParticipantResultOutcome, error)

// ParticipantResolveFunc 在持有原步骤锁时查询真实外部裁决，使用门禁指定的目标效果身份。
type ParticipantResolveFunc func(context.Context, ParticipantCommand, ParticipantResolveTarget) (ParticipantResultOutcome, error)

// ParticipantExecuteBinding 指定冻结定义步骤及其阶段对应的业务实现。
type ParticipantExecuteBinding struct {
	Definition     DefinitionArtifact
	Step           string
	Execute        ParticipantExecuteFunc
	CancelExternal ParticipantExternalCancelFunc
	Compensate     ParticipantCompensateFunc
	Resolve        ParticipantResolveFunc
}

// ParticipantExecuteOptions 固定同一参与方的受信协调端、事务来源和完整业务步骤。
type ParticipantExecuteOptions struct {
	Source    *natx.Source
	Inbox     ParticipantTransactionalInbox
	Outbox    ParticipantTransactionalOutbox
	Consumer  string
	Producer  string
	Owner     string
	Admission ParticipantExecutionAdmission
	Bindings  []ParticipantExecuteBinding
}

// ParticipantDelivery 表示已经确认提交的参与方命令处理责任。
type ParticipantDelivery uint8

const (
	ParticipantDeliveryCommitted ParticipantDelivery = iota + 1
	ParticipantDeliveryDuplicate
)

// ParticipantExecutor 在同一命名 SQL 事务确认 Inbox、步骤裁决和结果 Outbox。
type ParticipantExecutor struct {
	source    natx.Source
	inbox     ParticipantTransactionalInbox
	outbox    ParticipantTransactionalOutbox
	admission ParticipantExecutionAdmission
	consumer  string
	producer  string
	steps     map[capabilityStepKey]participantExecuteStep
	gate      participantExecuteSQL
}

// ParticipantTransactionalInbox 在参与方的原业务事务中保存命令去重事实。
type ParticipantTransactionalInbox interface {
	// Claim 业务作用：在原业务事务内占用命令的稳定去重身份。
	// 参数说明：
	// - ctx：持有固定参与方 SQL 事务的上下文。
	// - consumer：所有同一参与方实例共享的消费命名空间。
	// - message：原协调端命令 ID。
	// 返回：原事务中新接管或重复的裁决；后端失败时不执行本阶段业务。
	Claim(ctx context.Context, consumer, message string) (inbox.InboxClaim, error)
	// SourceIdentity 业务作用：使参与方在启动时验证 Inbox 属于自己的原事务来源。
	// 参数说明: 无。
	// 返回：已准备的真实来源代次，尚未准备时返回零值。
	SourceIdentity() natx.SourceIdentity
}

type participantExecuteStep struct {
	digest       string
	contract     DefinitionPayloadContract
	cancelMode   DefinitionCancelMode
	allowUnknown bool
	execute      ParticipantExecuteFunc
	cancel       ParticipantExternalCancelFunc
	compensate   ParticipantCompensateFunc
	resolve      ParticipantResolveFunc
}

// NewParticipantExecutor 业务作用：在运行前把每个本地步骤绑定到实际业务来源和同源结果写入权。
// 参数说明：
// - ctx：应用启动的独立预算。
// - options：固定业务来源、同源 Inbox 与 Outbox、稳定消费命名空间、参与方和协调端身份、租约及步骤配置。
// 返回：已核对必要 schema 与原定义合同的执行器，缺失或不符时拒绝。
func NewParticipantExecutor(ctx context.Context, options ParticipantExecuteOptions) (*ParticipantExecutor, error) {
	if natx.RequireIndependentContext(ctx) != nil || options.Source == nil || options.Inbox == nil || options.Outbox == nil || options.Admission == nil ||
		!validStructured(options.Consumer) || !validStructured(options.Producer) || !validStructured(options.Owner) ||
		len(options.Bindings) == 0 || len(options.Bindings) > MaxCapabilitySetMembers {
		return nil, ErrParticipantExecutionConfig
	}
	source := *options.Source
	identity := source.Identity()
	if identity.Generation == 0 || options.Inbox.SourceIdentity() != identity || options.Outbox.SourceIdentity() != identity {
		// 同名来源的其它代次不能与当前业务事务拼接去重或结果责任。
		return nil, ErrParticipantExecutionConfig
	}
	gate, err := participantExecuteQueries(identity.Driver)
	if err != nil {
		return nil, err
	}
	steps := make(map[capabilityStepKey]participantExecuteStep, len(options.Bindings))
	definitions := make(map[DefinitionKey]string, len(options.Bindings))
	for _, binding := range options.Bindings {
		detail, err := capabilityDefinitionStep(binding.Definition, binding.Step)
		key := capabilityStepKey{
			definition: binding.Definition.key,
			step:       binding.Step,
		}
		_, duplicate := steps[key]
		if err != nil || duplicate || detail.Owner != options.Owner || binding.Execute == nil ||
			binding.CancelExternal != nil && detail.CancelMode != DefinitionExternallyCancellable ||
			binding.Compensate != nil && detail.Compensation != DefinitionCompensable ||
			binding.Resolve != nil && detail.Resolution.Mode != DefinitionResolvePoll {
			return nil, ErrParticipantExecutionConfig
		}
		if prior, exists := definitions[key.definition]; exists && prior != binding.Definition.seal {
			// 本地同一版本必须由一份定义签发，不能拼接多个版本正文中的步骤。
			return nil, ErrParticipantExecutionConfig
		}
		definitions[key.definition] = binding.Definition.seal
		contract := DefinitionPayloadContract{ContentType: "application/json"}
		if detail.PayloadContract != nil {
			contract = *detail.PayloadContract
		}
		steps[key] = participantExecuteStep{
			digest:       binding.Definition.seal,
			contract:     contract,
			cancelMode:   detail.CancelMode,
			allowUnknown: detail.Resolution.Mode != "",
			execute:      binding.Execute,
			cancel:       binding.CancelExternal,
			compensate:   binding.Compensate,
			resolve:      binding.Resolve,
		}
	}
	if err := source.Run(ctx, func(txCtx context.Context) error {
		conn, err := source.Conn(txCtx)
		if err != nil {
			return err
		}
		return gate.verify(txCtx, conn)
	}); err != nil {
		return nil, ErrParticipantExecutionConfig
	}
	return &ParticipantExecutor{
		source:    source,
		inbox:     options.Inbox,
		outbox:    options.Outbox,
		admission: options.Admission,
		consumer:  options.Consumer,
		producer:  options.Producer,
		steps:     steps,
		gate:      gate,
	}, nil
}

// Execute 业务作用：处理已由入口认证的正向命令，仅在同源事务确认后确认原命令。
// 参数说明：
// - ctx：本次真实处理的独立预算，不能携带外层事务。
// - producer：原输入传输已认证的协调端身份。
// - command：通过公共命令合同复验的正向命令。
// - traceparent：原入口可选的合法链路。
// 返回：本地确认提交或确认重复。错误保留原协调端责任，并且不确认本次命令。
func (p *ParticipantExecutor) Execute(ctx context.Context, producer string, command ParticipantCommand, traceparent string) (ParticipantDelivery, error) {
	return p.process(ctx, producer, command, traceparent, ParticipantExecute, "")
}

// CancelLocal 业务作用：在原业务事务建立或重放本地可围栏步骤的真实取消裁决。
// 参数说明：
// - ctx：本次命令处理的独立期限和取消树。
// - producer：已经由 transport 认证的协调端身份。
// - command：已复验完整身份的取消命令。
// - traceparent：原入口可选的合法链路。
// 返回：取消事务提交时确认，重复确认保留原裁决。外部取消与只解决步骤拒绝走本地取消。
func (p *ParticipantExecutor) CancelLocal(ctx context.Context, producer string, command ParticipantCommand, traceparent string) (ParticipantDelivery, error) {
	return p.process(ctx, producer, command, traceparent, ParticipantCancel, DefinitionLocalFenceable)
}

// process 业务作用：把命令归因、阶段、租约和独立事务裁决绑定到同一处理入口。
// 参数说明：
// - ctx：由传输提供的独立请求范围。
// - producer：已认证的协调端身份。
// - command：通过 wire 校验的命令。
// - traceparent：可选的原链接。
// - phase：调用方固定入口支持的特定阶段。
// - cancelMode：取消入口必须与本地冻结类型一致，其它阶段为空。
// 返回：已有业务事实或本次独立提交已确认，失败时不授予远端确认责任。
func (p *ParticipantExecutor) process(ctx context.Context, producer string, command ParticipantCommand, traceparent string, phase ParticipantPhase, cancelMode DefinitionCancelMode) (ParticipantDelivery, error) {
	if p == nil || p.inbox == nil || natx.RequireIndependentContext(ctx) != nil {
		return 0, ErrParticipantExecutionUnavailable
	}
	identity := command.Identity()
	step, exists := p.steps[capabilityStepKey{
		definition: identity.Definition,
		step:       identity.Step,
	}]
	if producer != p.producer || identity.Phase != phase || !exists || step.digest != identity.DefinitionDigest ||
		phase == ParticipantCancel && (step.cancelMode != cancelMode || cancelMode == DefinitionExternallyCancellable && step.cancel == nil) ||
		phase == ParticipantCompensate && step.compensate == nil ||
		phase == ParticipantResolve && step.resolve == nil ||
		traceparent != "" && !validTraceparent(traceparent) || command.VerifyPayloadContract(step.contract.ContentType, step.contract.SchemaID) != nil {
		// 入站签名只证明发送者，只有确切本地实现与原步骤合同才能使用 Inbox 和业务连接。
		return 0, ErrParticipantExecutionContract
	}
	// 未持有本步骤的有效租约时禁止进入业务事务，等待原命令重投。
	if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
		return 0, ErrParticipantExecutionUnavailable
	}
	var delivery ParticipantDelivery
	err := p.source.Run(ctx, func(txCtx context.Context) error {
		var err error
		delivery, err = p.processInTransaction(txCtx, command, step, traceparent)
		return err
	})
	if err != nil {
		// 未知提交或回滚失败优先于内部错误分类，无法证明未提交时不得消耗隔离预算。
		failure, ok := err.(*natx.RunError)
		if !ok || failure.RollbackError != nil || failure.CommitOutcome == natx.CommitUnknown || failure.Kind == natx.RollbackFailure {
			return 0, ErrParticipantExecutionUnavailable
		}
		if errors.Is(err, ErrParticipantExecutionContract) {
			return 0, ErrParticipantExecutionContract
		}
		// 只有原事务确认回滚或数据库明确拒绝提交时，才允许传输按普通失败计次。
		if failure.Kind == natx.BusinessRollback || failure.Kind == natx.RollbackOnly || failure.CommitOutcome == natx.CommitRejected {
			// 等待连接或步骤锁期间可能失权，当前副本无资格时继续保留原命令。
			if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
				return 0, ErrParticipantExecutionUnavailable
			}
			return 0, errParticipantRolledBack
		}
		return 0, ErrParticipantExecutionUnavailable
	}
	return delivery, nil
}

// processInTransaction 业务作用：在同一原事务内串联 Inbox、当前阶段裁决和稳定结果。
// 参数说明：
// - ctx：参与方固定来源的活跃事务。
// - command：入口已复验的完整参与方命令。
// - step：本地冻结的唯一业务实现与正文合同。
// - traceparent：合法的可选命令链路。
// 返回：已准备的命令结果，外层负责最终提交；任一失败返回错误让全部事务副作用回滚。
func (p *ParticipantExecutor) processInTransaction(ctx context.Context, command ParticipantCommand, step participantExecuteStep, traceparent string) (ParticipantDelivery, error) {
	identity := command.Identity()
	if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
		// 取得连接可能等待，入口的租约证据不能跨过这段等待。
		return 0, ErrParticipantExecutionUnavailable
	}
	claim, err := p.inbox.Claim(ctx, p.consumer, identity.CommandID)
	if err != nil || !claim.Valid() {
		return 0, ErrParticipantExecutionUnavailable
	}
	if !claim.ShouldProcess() {
		return ParticipantDeliveryDuplicate, nil
	}
	conn, err := p.source.Conn(ctx)
	if err != nil {
		return 0, ErrParticipantExecutionUnavailable
	}
	var outcome ParticipantResultOutcome
	switch {
	case identity.Phase == ParticipantCancel && step.cancelMode == DefinitionExternallyCancellable:
		outcome, err = p.cancelExternalLocked(ctx, conn, command, step.cancel)
	case identity.Phase == ParticipantCancel:
		outcome, err = p.cancelLocalLocked(ctx, conn, identity)
	case identity.Phase == ParticipantCompensate:
		outcome, err = p.compensateLocked(ctx, conn, command, step.compensate)
	case identity.Phase == ParticipantResolve:
		outcome, err = p.resolveLocked(ctx, conn, command, step.resolve)
	case identity.Phase == ParticipantExecute:
		outcome, err = p.executeLocked(ctx, conn, command, step)
	default:
		return 0, ErrParticipantExecutionContract
	}
	if err != nil {
		return 0, err
	}
	if outcome.Status != "" {
		if err := p.appendResult(ctx, command, outcome, traceparent); err != nil {
			return 0, err
		}
	}
	return ParticipantDeliveryCommitted, nil
}

// executeLocked 业务作用：按原行锁裁决是否执行业务、复用已有正向事实或遵守取消屏障。
// 参数说明：
// - ctx：包含本次 Inbox 的原事务上下文。
// - conn：共享的同源事务连接。
// - command：已通过身份和租约复验的正向命令。
// - step：冻结的正文和阶段合同。
// 返回：实际正向结果；已取消时仅确认 Inbox 并返回空裁决，失败撤销原事务。
func (p *ParticipantExecutor) executeLocked(ctx context.Context, conn natx.DBTX, command ParticipantCommand, step participantExecuteStep) (ParticipantResultOutcome, error) {
	identity := command.Identity()
	state, err := p.gate.admit(ctx, conn, identity)
	if err != nil {
		return ParticipantResultOutcome{}, err
	}
	if state == participantGateCancelled {
		// 已持久化的取消屏障封闭正向效果。本次只提交去重事实，不能产生正向结果。
		return ParticipantResultOutcome{}, nil
	}
	outcome := ParticipantResultOutcome{Status: ParticipantResultStatus(state)}
	if state == participantGatePending {
		if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
			// 等待步骤锁期间失权时回滚原门禁和 Inbox，不能再开始业务正文。
			return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
		}
		outcome, err = step.execute(ctx, command)
		if err != nil {
			return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
		}
		if outcome.Status == ParticipantUnknown && !step.allowUnknown {
			outcome = ParticipantResultOutcome{
				Status:     ParticipantHalted,
				ReasonCode: "unknown_not_allowed",
			}
		} else {
			outcome = participantBusinessOutcome(outcome)
		}
		if !validParticipantResultOutcome(ParticipantExecute, outcome) {
			return ParticipantResultOutcome{}, ErrParticipantExecutionContract
		}
		if err := p.gate.settle(ctx, conn, identity, outcome.Status); err != nil {
			return ParticipantResultOutcome{}, err
		}
	}
	return outcome, nil
}

// participantBusinessOutcome 业务作用：保留外部业务裁决，只让稳定低敏原因进入结果事件。
// 参数说明：
// - outcome：阶段业务函数给出的实际裁决。
// 返回：正向、补偿或查询成功没有原因，其它裁决携带合法原因或固定替代码。
func participantBusinessOutcome(outcome ParticipantResultOutcome) ParticipantResultOutcome {
	if outcome.Status == ParticipantSucceeded {
		outcome.ReasonCode = ""
	} else if len(outcome.ReasonCode) > 64 || !validStructured(outcome.ReasonCode) {
		// 非法原因不能泄露业务原文，也不能使已产生的效果因结果合同失败而重做。
		outcome.ReasonCode = "participant_reason_code_invalid"
	}
	return outcome
}

// appendResult 业务作用：把已裁决阶段结果加入原业务事务，供协调器以同一事件身份收口。
// 参数说明：
// - ctx：派发当前阶段的原本地事务。
// - command：定义结果归因和事件身份的原命令。
// - outcome：已经通过当前阶段允许状态校验的真实裁决。
// - traceparent：收到命令时的可选原链路。
// 返回：结果追加成功时交由原事务提交；协议或写入失败撤销业务事实的提交。
func (p *ParticipantExecutor) appendResult(ctx context.Context, command ParticipantCommand, outcome ParticipantResultOutcome, traceparent string) error {
	result, err := NewParticipantResult(command, outcome)
	if err != nil {
		return ErrParticipantExecutionContract
	}
	trace, _ := natelemetry.ParseTraceparent(traceparent)
	if traceparent != "" {
		trace, _ = trace.Child(natelemetry.RandomSpanID())
	}
	event, err := result.OutboxEvent(trace.Traceparent())
	if err != nil {
		return ErrParticipantExecutionContract
	}
	tenant, err := outbox.NewOutboxWriteContext(command.Identity().Definition.TenantID)
	if err != nil {
		return ErrParticipantExecutionContract
	}
	// 业务事实、持久门禁与结果事件共享同一事务。结果追加失败时不能独立提交任何前置写入。
	if err := p.outbox.AppendTransactionalWithContext(ctx, tenant, event); err != nil {
		return ErrParticipantExecutionUnavailable
	}
	return nil
}
