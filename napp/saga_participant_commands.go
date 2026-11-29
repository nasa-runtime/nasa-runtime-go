package napp

import (
	"context"
	"time"

	saga "nasa/nasaga-runtime"
)

// SagaParticipantCommandOptions 固定当前 Service 参与端的真实命令入口与同源业务实现。
type SagaParticipantCommandOptions struct {
	Executor        saga.ParticipantExecuteOptions
	Authenticator   *saga.ParticipantHTTPAuthenticator
	RequestTimeout  time.Duration
	MaxCommandBytes int
	MaxPayloadBytes int
	MaxInFlight     int
}

// BindSagaParticipantCommands 业务作用：准备并绑定同一 Service 的唯一命令处理器，由该应用负责收口实际请求。
// 参数说明：
// - ctx：当前初始化阶段的独立准备期限。
// - scope：已声明依赖 SagaParticipantInitializer 的初始化作用域。
// - options：执行器合同、共享重放认证和 HTTP 容量。执行器准入由当前应用提供。
// 返回：按 Path 挂载的处理器。合同冲突、缺少执行阶段或无法接管清理责任则拒绝。
func BindSagaParticipantCommands(ctx context.Context, scope *Scope, options SagaParticipantCommandOptions) (*saga.ParticipantHTTPCommandHandler, error) {
	managed, err := LookupSagaParticipant(scope)
	if err != nil {
		return nil, err
	}
	if options.Executor.Admission != nil || !managed.commandsBound.CompareAndSwap(false, true) {
		// 同一副本只有一个向已登记步骤提供交易权的命令入口，不能从自定义准入借权。
		return nil, ErrSagaParticipantPlan
	}
	published := false
	defer func() {
		if !published {
			managed.commandsBound.Store(false)
		}
	}()
	options.Executor.Admission = managed
	executor, err := saga.NewParticipantExecutor(ctx, options.Executor)
	if err != nil {
		return nil, err
	}
	handler, err := saga.NewParticipantHTTPCommandHandler(saga.ParticipantHTTPCommandOptions{
		Authenticator:   options.Authenticator,
		Executor:        executor,
		Capabilities:    managed.set,
		Ready:           managed.commandsReady,
		RequestTimeout:  options.RequestTimeout,
		MaxCommandBytes: options.MaxCommandBytes,
		MaxPayloadBytes: options.MaxPayloadBytes,
		MaxInFlight:     options.MaxInFlight,
	})
	if err != nil {
		return nil, err
	}
	// 将排干动作交给原应用之后才能给监听器挂载，确保底层事务依赖晚于真实请求退出。
	if err := RegisterInitializerCleanup(scope, "saga-participant-commands", handler.Close); err != nil {
		_ = handler.Close(ctx)
		return nil, err
	}
	published = true
	return handler, nil
}

// commandsReady 业务作用：在消耗共享重放资格前核对当前应用和同一副本的完整租约。
// 参数说明: 无。
// 返回：当前 Service 允许业务接流且整批步骤的最早单调期限有效时为真。
func (p *ManagedSagaParticipant) commandsReady() bool {
	ready := false
	err := p.app.admitReady(func() error {
		ready = !p.set.ReadyUntil().IsZero()
		return nil
	})
	return err == nil && ready
}
