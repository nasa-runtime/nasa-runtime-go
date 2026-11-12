package namapper_pgsql

import (
	"context"
	"errors"
	"strings"

	"nasa/nalog"
	core "nasa/namapper-core"
	"nasa/natx"
)

var ErrCommandFailed = errors.New("namapper-pgsql: PostgreSQL command failed")
var ErrCommandResult = errors.New("namapper-pgsql: incomplete PostgreSQL command result")
var ErrAffectedCapacity = errors.New("namapper-pgsql: command affected-row capacity exceeded")

type CommandConfig struct {
	Method          string
	Nodes           []core.SQLNode
	MaxAffectedRows uint64
	CacheClear      *CommandCacheClearConfig
}

type CommandResult struct {
	RowsAffected uint64
	CacheClear   *CommandCacheClear
}

type Command struct {
	state *commandState
}

type commandState struct {
	client  *clientState
	method  core.MapperMethod
	slot    int
	sql     string
	binds   int
	maximum uint64
	clear   *commandCacheClearBinding
	faults  [7]nalog.EventGate
}

type commandFailure struct {
	stage string
	cause error
}

// NewCommand 业务作用：冻结同源mandatory事务中的静态INSERT、UPDATE或DELETE及影响行数上限，禁止隐式切换为DDL或自动事务。
// 参数说明：
// - ctx：独立启动context，不得携带SQL作用域。
// - client：已经绑定实际PostgreSQL来源及静态目录的client。
// - config：精确方法、结构化节点与正影响行数上限；语句首词须与声明一致，可选CacheClear冻结完整授权目录及原缓存owner。
// 返回：不可变命令；来源、领域、模板、前导语句或容量不成立时拒绝，不执行SQL或安装全局状态。
func NewCommand(ctx context.Context, client *Client, config CommandConfig) (*Command, error) {
	if ctx == nil || client == nil || client.state == nil || config.MaxAffectedRows == 0 {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	state := client.state
	clear, err := bindCommandCacheClear(config.CacheClear)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	if err := natx.RequireIndependentContext(ctx); err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	method, err := state.catalog.Lookup(config.Method)
	if err != nil {
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	description, err := method.Description()
	if err != nil || description.Driver != "postgresql" || description.Datasource != state.identity.Name || description.TxMode != "mandatory" {
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	switch description.Operation {
	case "insert", "update", "delete":
	default:
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	sqlText, binds, err := core.RenderPostgres(config.Nodes)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	leading, _, _ := strings.Cut(sqlText, " ")
	if sqlText != description.SQLTemplate || !strings.EqualFold(leading, description.Operation) {
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	slot, err := method.Slot()
	if err != nil {
		return nil, ErrMethodMismatch
	}
	command := &Command{state: &commandState{
		client:  state,
		method:  method,
		slot:    slot,
		sql:     sqlText,
		binds:   binds,
		maximum: config.MaxAffectedRows,
		clear:   clear,
	}}
	observePreparation(ctx, true)
	queryLogger.InfoContext(ctx, "PostgreSQL Mapper command bound", "operation", "command_bound", "source_generation", state.identity.Generation, "method_slot", slot, "max_affected_rows", config.MaxAffectedRows)
	return command, nil
}

// Run 业务作用：在绑定Source的原活跃事务内执行一次prepared写入并完整核验结果，失败或超影响量保留为rollback-only。
// 参数说明：
// - ctx：原同源事务context，不创建或自动提交外层事务。
// - args：按占位符顺序提供的稳定参数，只复制外层列表，不插值SQL或自动重试。
// 返回：完整非负影响量；启用清理时附独立观察句柄，须在事务外等待；零影响仍登记清理，成功不表示外层已经提交。
func (c *Command) Run(ctx context.Context, args []any) (CommandResult, error) {
	if ctx == nil || c == nil || c.state == nil {
		observePreparation(ctx, false)
		return CommandResult{}, ErrInvalid
	}
	state := c.state
	var clear *CommandCacheClear
	var transaction func(context.Context, func() error, *int) error
	if state.clear != nil {
		transaction = func(ctx context.Context, action func() error, category *int) (err error) {
			clear, err = state.clear.run(ctx, action, category)
			return err
		}
	}
	result, err := runBound(ctx, boundCall[CommandResult]{
		client: state.client,
		method: state.method,
		binds:  state.binds,
		kind:   "command",
		mode:   "mandatory",
		driver: state.client.identity.Driver,
		rows: func(result CommandResult) uint64 {
			return result.RowsAffected
		},
		execute:     state.execute,
		transaction: transaction,
		fail: func(stage string, cause error) error {
			return commandFailure{
				stage: stage,
				cause: cause,
			}
		},
		observe: func(ctx context.Context, category int, result CommandResult, success bool, managedError bool) {
			state.observe(ctx, category, result.RowsAffected, success, managedError)
		},
	}, args)
	if err != nil {
		return CommandResult{}, err
	}
	result.CacheClear = clear
	return result, nil
}

// execute 业务作用：在已复验的原连接上真实prepare和执行DML，结果及语句关闭确认后才交付元数据。
// 参数说明：
// - ctx：原事务context，各阶段不刷新预算。
// - conn：绑定Source复验后的原事务连接。
// - args：已经按prepared数量冻结的参数列表。
// - category：保存固定失败类别，供保护生效后的诊断使用。
// 返回：完整影响量；元数据、影响量或关闭失败均保留原因并使外层事务只能回滚。
func (s *commandState) execute(ctx context.Context, conn natx.DBTX, args []any, category *int) (result CommandResult, err error) {
	*category = 2
	statement, cause := conn.PrepareContext(ctx, s.sql)
	if cause != nil {
		return result, commandFailure{
			stage: "prepare",
			cause: cause,
		}
	}
	defer func() {
		if cause := statement.Close(); cause != nil {
			*category = 5
			err = errors.Join(err, commandFailure{
				stage: "statement_close",
				cause: cause,
			})
		}
	}()
	// 宿主Valuer不能在标准库持有事务借用锁期间异常退出，否则后续回滚无法收敛。
	if cause := resolveArguments(args); cause != nil {
		*category = 1
		return result, commandFailure{
			stage: "argument_value",
			cause: cause,
		}
	}
	native, cause := statement.ExecContext(ctx, args...)
	if cause != nil {
		return result, commandFailure{
			stage: "execute",
			cause: cause,
		}
	}
	*category = 3
	if native == nil {
		return result, commandFailure{
			stage: "result",
			cause: ErrCommandResult,
		}
	}
	affected, cause := native.RowsAffected()
	if cause != nil {
		return result, commandFailure{
			stage: "rows_affected",
			cause: cause,
		}
	}
	// PostgreSQL驱动以非负int64交付命令影响量，负值不能按位重解释为已确认的巨大成功结果。
	if affected < 0 {
		return result, commandFailure{
			stage: "rows_affected",
			cause: ErrCommandResult,
		}
	}
	result = CommandResult{
		RowsAffected: uint64(affected),
	}
	// 影响量超限必须以失败退出原嵌套作用域，阻止本条及此前写入在错误被忽略后部分提交。
	if result.RowsAffected > s.maximum {
		*category = 4
		return result, commandFailure{
			stage: "affected_limit",
			cause: ErrAffectedCapacity,
		}
	}
	return result, nil
}

// Error 业务作用：普通命令错误仅公开固定阶段，不展开SQL、参数或原始失败。
// 参数说明: 无。
// 返回：稳定阶段摘要。
func (e commandFailure) Error() string {
	return "namapper-pgsql: PostgreSQL command " + e.stage + " failed"
}

// Unwrap 业务作用：为业务显式保留原事务、驱动及元数据失败证据，不依赖错误正文裁决。
// 参数说明: 无。
// 返回：稳定命令失败类别及原原因；原原因可能敏感，由业务处理和脱敏。
func (e commandFailure) Unwrap() []error {
	return []error{
		ErrCommandFailed,
		e.cause,
	}
}

// GoString 业务作用：详细错误格式化同样保护原始业务材料。
// 参数说明: 无。
// 返回：固定阶段摘要。
func (e commandFailure) GoString() string {
	return e.Error()
}

// String 业务作用：命令默认诊断不展开SQL、来源或prepared参数结构。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Command) String() string {
	return "namapper_pgsql.Command"
}

// GoString 业务作用：详细格式化同样保持写入声明不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Command) GoString() string {
	return c.String()
}
