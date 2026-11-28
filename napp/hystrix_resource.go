package napp

import (
	"context"
	"net/http"

	"nasa/hystrix"
)

// ManagedHystrixCommand 固定应用、命令代次与原隔离预算。
type ManagedHystrixCommand struct {
	gate    *Gate
	command *hystrix.Command
}

// HystrixCommand 业务作用：按应用启动配置中的准确名称取得现役命令。
// 参数说明：
// - name：原显式命令名称。
// 返回：属于当前应用的可执行句柄。未接流、停机、缺少配置或名称时拒绝。
func (a *Application) HystrixCommand(name string) (*ManagedHystrixCommand, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	owner, err := lookupReadyInitializerResource[*applicationHystrix](a, HystrixInitializer, hystrixRuntimeResource)
	if err != nil {
		return nil, err
	}
	return owner.commandHandle(name)
}

// LookupHystrixCommand 业务作用：为原 Service 或 Batch 的下游初始化器绑定启动代命令。
// 参数说明：
// - scope：显式声明 HystrixInitializer 依赖的当前阶段权限。
// - name：原启用命令名称。
// 返回：原命令句柄。配置未发布、名称缺失或依赖失效时拒绝。
func LookupHystrixCommand(scope *Scope, name string) (*ManagedHystrixCommand, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[*applicationHystrix](scope, HystrixInitializer, hystrixRuntimeResource)
	if err != nil {
		return nil, err
	}
	return handle.value.commandHandle(name)
}

// commandHandle 业务作用：从本代冻结目录构造只带执行权的明确命令。
// 参数说明：
// - name：已经校验的原命令名称。
// 返回：绑定同一应用门禁与原命令的句柄，缺名时拒绝。
func (o *applicationHystrix) commandHandle(name string) (*ManagedHystrixCommand, error) {
	command, exists := o.commands[name]
	if !exists {
		return nil, ErrResourceMissing
	}
	return &ManagedHystrixCommand{
		gate:    o.app.gate,
		command: command,
	}, nil
}

// Run 业务作用：按本应用及命令代次的接纳资格执行受限业务。
// 参数说明：
// - ctx：业务调用原取消及期限。
// - fn：同步业务正文，实际退出由原命令代保有。
// 返回：正文结果、并发拒绝或等待超时。原应用停止后不接纳新工作。
func (c *ManagedHystrixCommand) Run(ctx context.Context, fn func(context.Context) error) error {
	if c == nil || c.gate == nil || c.command == nil {
		return ErrResourceInvalid
	}
	if err := admitHystrixApplication(c.gate); err != nil {
		return err
	}
	return c.command.Run(ctx, fn)
}

// Handler 业务作用：把 HTTP 正文接到确切命令的原并发、响应期限和应用门禁。
// 参数说明：
// - next：原业务 handler。
// 返回：保存原应用和原命令的 HTTP 入口，停机时返回 503，非法句柄或正文拒绝绑定。
func (c *ManagedHystrixCommand) Handler(next http.Handler) (http.Handler, error) {
	if c == nil || c.gate == nil || c.command == nil || next == nil {
		return nil, ErrResourceInvalid
	}
	return gatedHystrixHandler(c.gate, c.command.Handler(next)), nil
}

// HystrixDispatch 业务作用：把项目 HTTP 入口接到当前应用固定的受管路由代次。
// 参数说明：
// - next：原业务 handler，在实际规则允许时调用。
// 返回：绑定本应用固定目录的路由入口，未就绪、关闭、未启用或非法正文时拒绝。
func (a *Application) HystrixDispatch(next http.Handler) (http.Handler, error) {
	if next == nil {
		return nil, ErrResourceInvalid
	}
	owner, err := lookupReadyInitializerResource[*applicationHystrix](a, HystrixInitializer, hystrixRuntimeResource)
	if err != nil {
		return nil, err
	}
	return gatedHystrixHandler(owner.app.gate, owner.runtime.Dispatch(next)), nil
}

// LookupHystrixDispatch 业务作用：让依赖 Hystrix 的下游初始化器在接流前装配原应用路由。
// 参数说明：
// - scope：确切依赖和本次初始化阶段权限。
// - next：通过隔离屏障后才调用的业务 handler。
// 返回：生命周期绑定的路由入口。仍在启动或已经停机时，请求均不能通过。
func LookupHystrixDispatch(scope *Scope, next http.Handler) (http.Handler, error) {
	if next == nil {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[*applicationHystrix](scope, HystrixInitializer, hystrixRuntimeResource)
	if err != nil {
		return nil, err
	}
	owner := handle.value
	return gatedHystrixHandler(owner.app.gate, owner.runtime.Dispatch(next)), nil
}

// gatedHystrixHandler 业务作用：检查原应用接纳资格后交给原命令或路由代次执行真实 HTTP。
// 参数说明：
// - gate：绑定后不替换的原应用门禁。
// - handler：原受管代次的实际 HTTP 入口。
// 返回：接纳后交付原响应；准备或停止期返回 503。
func gatedHystrixHandler(gate *Gate, handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := admitHystrixApplication(gate); err != nil {
			http.Error(w, "isolation unavailable", http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	})
}

// admitHystrixApplication 业务作用：在线性化点复验原应用授权，准备或停止期不进入受管代。
// 参数说明：
// - gate：本资源所属应用的独立接流门禁。
// 返回：接流当前有效时为 nil；真实执行在原命令代内单独取得排干责任。
func admitHystrixApplication(gate *Gate) error {
	// 应用停止后不转交新工作，已接纳任务继续由原代完成和统计。
	return gate.Admit(func() error {
		return nil
	})
}
