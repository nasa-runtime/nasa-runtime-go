package namapper_pgsql

import (
	"context"
	"log/slog"

	core "nasa/namapper-core"
	"nasa/natx"
)

// CommandCacheClearConfig 为一个静态写命令绑定完整授权的物理缓存命名空间，不从运行期请求选择缓存或关联图。
type CommandCacheClearConfig struct {
	Cache     *core.SingleFlightMapperL2Cache
	Catalog   *core.MapperCacheCatalog
	Namespace string
	FlushRefs bool
}

type commandCacheClearBinding struct {
	cache   core.SingleFlightMapperL2Cache
	targets []string
}

// CommandCacheClear 仅交付原事务结束后的清理事实，业务不能通过该观察句柄撤销已经登记的清理意图。
type CommandCacheClear struct {
	state *commandCacheClearState
}

type commandCacheClearState struct {
	ticket       core.MapperCacheClearReservation
	notification natx.Notification
	workerDone   chan struct{}
}

// bindCommandCacheClear 业务作用：在宿主context回调前冻结原缓存owner与固定目录的一层清理目标。
// 参数说明：
// - config：nil表示未启用；否则必须提供有效原owner、固定目录、已授权物理命名空间与关联政策。
// 返回：私有不可变绑定或声明失败，不取得容量、不执行缓存或SQL，也不推断命名空间的业务权限。
func bindCommandCacheClear(config *CommandCacheClearConfig) (*commandCacheClearBinding, error) {
	if config == nil {
		return nil, nil
	}
	if config.Cache == nil || config.Catalog == nil {
		return nil, ErrInvalid
	}
	cache, catalog := *config.Cache, *config.Catalog
	targets, err := catalog.ClearTargets(config.Namespace, config.FlushRefs)
	if err != nil {
		return nil, err
	}
	if _, err := cache.Snapshot(); err != nil {
		return nil, err
	}
	return &commandCacheClearBinding{
		cache:   cache,
		targets: targets,
	}, nil
}

// run 业务作用：在原同源事务责任内先预留清理容量，再执行SQL并登记仅在确认提交后执行的动作。
// 参数说明：
// - ctx：已通过原Source资格及参数数量门禁的事务context，原嵌套责任覆盖全部登记和收尾。
// - action：完整SQL、结果核验、资源关闭及数据库诊断，不包含外层提交。
// - category：为容量或登记拒绝保留固定阶段，不伪造尚未进入的数据库尝试。
// 返回：成功登记的独立观察句柄；失败、panic或Goexit撤销未登记票据，登记失败使原事务只能回滚。
func (b *commandCacheClearBinding) run(ctx context.Context, action func() error, category *int) (*CommandCacheClear, error) {
	*category = 0
	ticket, err := b.cache.ReserveClear(ctx, b.targets)
	if err != nil {
		return nil, commandFailure{
			stage: "cache_reserve",
			cause: err,
		}
	}
	registered := false
	defer func() {
		if !registered {
			_, _ = ticket.Cancel()
		}
	}()
	if err := action(); err != nil {
		return nil, err
	}
	state := &commandCacheClearState{
		ticket:     *ticket,
		workerDone: make(chan struct{}),
	}
	observer, cancel := context.WithCancel(context.Background())
	notification, err := natx.AfterCommit(ctx, func(original context.Context) error {
		// 原提交已确认，先让仅负责未确认清理的等待栈真实退出，再把原回调预算交给唯一执行者。
		cancel()
		<-state.workerDone
		_, err := state.ticket.Execute(original)
		return err
	})
	if err != nil {
		cancel()
		*category = 0
		return nil, commandFailure{
			stage: "cache_register",
			cause: err,
		}
	}
	state.notification = *notification
	// 只有登记成功才启动一份等待，票据容量覆盖未裁决事务；原事务不会在嵌套登记尚未退出时提交。
	go state.discardUnconfirmed(observer, cancel)
	registered = true
	queryLogger.DebugContext(ctx, "PostgreSQL Mapper cache clear deferred", "operation", "command_cache_clear_deferred", "requested", len(b.targets))
	return &CommandCacheClear{state: state}, nil
}

// discardUnconfirmed 业务作用：等待原通知裁决，只有没有确认提交时才撤销清理，不触发远端删除。
// 参数说明：
// - ctx：仅用于本地等待的独立预算，确认提交的回调会终止它，不作为缓存SDK预算。
// - cancel：回收本次本地观察context，不能取消原事务或正在执行的SDK。
// 返回：清理或等待栈真实退出后发布完成；撤销日志异常也不能泄漏票据或让panic退出进程。
func (s *commandCacheClearState) discardUnconfirmed(ctx context.Context, cancel context.CancelFunc) {
	defer close(s.workerDone)
	defer cancel()
	defer func() {
		_ = recover()
	}()
	if s.notification.Wait(ctx) == natx.ErrCommitUnconfirmed {
		// 未确认提交不能删除缓存；Cancel先撤销执行权，且其自身defer负责异常日志后的真实归还。
		_, _ = s.ticket.Cancel()
	}
}

// Wait 业务作用：在登记事务之外观察真实提交后清理或未确认撤销，不将观察超时变成完成或释放。
// 参数说明：
// - ctx：本次独立观察预算，不替代原事务或提交回调context；不得在登记事务内部等待自身提交。
// 返回：真实清理报告与独立原因；未确认提交保留ErrCommitUnconfirmed，通知失败不改写原事务已确认的提交事实，可重复等待。
func (c *CommandCacheClear) Wait(ctx context.Context) (core.MapperCacheClearReport, error) {
	if c == nil || c.state == nil || ctx == nil {
		return core.MapperCacheClearReport{}, ErrInvalid
	}
	state := c.state
	cause := state.notification.Wait(ctx)
	select {
	case <-state.workerDone:
	default:
		select {
		case <-state.workerDone:
		case <-ctx.Done():
			return core.MapperCacheClearReport{}, ctx.Err()
		}
	}
	report, err := state.ticket.Wait(ctx)
	if cause != nil {
		return report, cause
	}
	return report, err
}

// String 业务作用：默认格式化不展开清理目标、原通知或缓存引用。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c CommandCacheClear) String() string {
	return "namapper_pgsql.CommandCacheClear"
}

// GoString 业务作用：详细格式化同样保持原清理材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c CommandCacheClear) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构化日志不遍历清理目标或控制句柄。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c CommandCacheClear) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
