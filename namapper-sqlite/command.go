package namappersqlite

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"nasa/nalog"
	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrCommandFailed = errors.New("namapper-sqlite: command failed")
var ErrCommandResult = errors.New("namapper-sqlite: command result rejected")
var ErrAffectedCapacity = errors.New("namapper-sqlite: affected-row capacity exceeded")
var ErrTotalChangesCapacity = errors.New("namapper-sqlite: total-change capacity exceeded")

type CommandFailureStage uint8

const (
	CommandSource CommandFailureStage = iota
	CommandArguments
	CommandStatement
	CommandResultRejected
	CommandAffectedLimit
	CommandTotalLimit
	CommandCanceled
	CommandDeadline
	CommandInterrupted
)

type CommandError struct {
	Stage  CommandFailureStage
	cause  error
	native NativeFailure
}

type CommandConfig struct {
	Method          string
	Nodes           []core.SQLNode
	Options         sqlite.StatementOptions
	MaxAffectedRows uint64
	MaxTotalChanges uint64
}

type CommandResult struct {
	RowsAffected uint64
	TotalChanges uint64
}

type Command struct {
	state *commandState
}

type commandState struct {
	client   *clientState
	method   core.MapperMethod
	sql      string
	binds    int
	slot     int
	options  sqlite.StatementOptions
	affected uint64
	total    uint64
	native   sqlite.StatementObserver
	faults   [9]nalog.EventGate
}

// NewCommand 业务作用：冻结原SQLite来源、mandatory方法和明确DML模板，影响量门禁不能被独立自动提交绕开。
// 参数说明：
// - ctx：独立启动context，不接受受管SQL域。
// - client：固定原来源和静态目录的client。
// - config：精确方法、基础SQL节点、完整Write=true预算及直接/累计变更各自正上限。
// 返回：完整不可变命令；只接受以INSERT、UPDATE或DELETE起始且与目录一致的声明，不prepare或执行SQL。
func NewCommand(ctx context.Context, client *Client, config CommandConfig) (*Command, error) {
	if ctx == nil || client == nil || client.state == nil || !config.Options.Write || config.MaxAffectedRows == 0 || config.MaxTotalChanges == 0 {
		observePreparation(false)
		return nil, ErrInvalid
	}
	state, options, affected, total := client.state, config.Options, config.MaxAffectedRows, config.MaxTotalChanges
	if _, err := sqlite.NewStatement("SELECT 1", nil, options); err != nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	method, err := state.catalog.Lookup(config.Method)
	if err != nil {
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	description, err := method.Description()
	if err != nil || description.Driver != "sqlite" || description.Datasource != state.identity.Name || description.TxMode != "mandatory" {
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	switch description.Operation {
	case "insert", "update", "delete":
	default:
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	text, binds, err := core.RenderSQLite(config.Nodes)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	if text != description.SQLTemplate || dmlOperation(text) != description.Operation {
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	slot, err := method.Slot()
	if err != nil {
		return nil, ErrMethodMismatch
	}
	native := state.native.observers[slot]
	if _, err := state.source.CheckTransactionScope(ctx, sqlite.TransactionForbidden); err != nil {
		observePreparation(false)
		return nil, err
	}
	command := &Command{state: &commandState{
		client:   state,
		method:   method,
		sql:      text,
		binds:    binds,
		slot:     slot,
		options:  options,
		affected: affected,
		total:    total,
		native:   native,
	}}
	observePreparation(true)
	mapperLogger.Info("SQLite Mapper command bound", "operation", "command_bound", "source_id", state.identity.OwnerID, "method_slot", slot, "max_affected_rows", affected, "max_total_changes", total)
	return command, nil
}

// Run 业务作用：只在原同源活跃事务内执行DML并核对直接与累计影响量，任何失败在诊断前保留原事务失败。
// 参数说明：
// - ctx：原环境事务context，不创建BEGIN、独立连接或自动提交。
// - args：有序显式SQLValue，调用期间对象图须稳定，不插值或隐式转换。
// 返回：完整直接/累计影响量，零命中合法；失败不返回部分元数据，不交付RETURNING行或推断主键，成功不是外层commit证明。
func (c *Command) Run(ctx context.Context, args []sqlite.SQLValue) (CommandResult, error) {
	if c == nil || c.state == nil || ctx == nil {
		observePreparation(false)
		return CommandResult{}, ErrInvalid
	}
	state := c.state
	bound := &queryContext{
		Context: ctx,
		maximum: time.Now().Add(state.options.Timeout),
	}
	return observeCall(state.client.calls, state.method, func(scope *core.MapperCallScope) (CommandResult, core.MapperCallOutcome, error) {
		result, err := state.execute(bound, args, scope)
		return result, commandCallOutcome(err), err
	})
}

// execute 业务作用：在原Source资格与事务责任中完成真实命令及终态，观测降级不能另取连接或改变业务返回。
// 参数说明：
// - bound：原方法入场预算，不因观察或日志重新起算。
// - args：原稳定显式参数图。
// - call：原静态逻辑观察scope，nil只表示未登记而非免除SQL资格门禁。
// 返回：完整命令结果或原固定包装；Source门禁、双影响量和失败撤权均保持原次序。
func (state *commandState) execute(bound *queryContext, args []sqlite.SQLValue, call *core.MapperCallScope) (CommandResult, error) {
	stage := CommandSource
	var result CommandResult
	entered, callbackFailed := false, false
	var nativeReport sqlite.StatementReport
	err := state.client.source.WithExecution(bound, sqlite.TransactionRequired, func(scopeContext context.Context, connection *sqlite.Connection) (cause error) {
		entered = true
		bodyReturned, observed := false, false
		nativeObserved := false
		defer func() {
			if !observed {
				connection.Reject()
			}
			defer func() {
				if !bodyReturned {
					state.observe(CommandInterrupted, false, CommandResult{}, classifyNativeFailure(nativeReport.FailureCode))
				}
			}()
			if !nativeObserved {
				nativeObserved = true
				state.client.observeNativeCompletion("command", state.slot, state.method, nativeReport)
			}
		}()
		state.client.calls.observeRegistration(call != nil, state.client.identity.OwnerID)
		stage = CommandArguments
		if len(args) != state.binds {
			cause = ErrArgumentCount
		} else {
			var statement *sqlite.Statement
			statement, cause = sqlite.NewStatement(state.sql, args, state.options)
			if cause == nil {
				stage = CommandStatement
				if call != nil {
					_ = call.SetPath(core.MapperCallDatabase)
				}
				var native *sqlite.SQLResult
				// 原生执行历史在完整SQL收口后发布，之后影响量拒绝或事务回滚不能抹去曾执行的事实。
				native, cause = connection.RunObserved(scopeContext, statement, &state.native, &nativeReport)
				if cause == nil {
					// 先确认完整原生元数据，再按两个不同影响范围裁决；RETURNING即使零行仍有列，不能绕过命令合同。
					stage = CommandResultRejected
					if native == nil || native.ReadOnly || len(native.Columns) != 0 || len(native.Rows) != 0 || native.DirectChanges < 0 || native.Changes < native.DirectChanges {
						cause = ErrCommandResult
					} else {
						result = CommandResult{
							RowsAffected: uint64(native.DirectChanges),
							TotalChanges: uint64(native.Changes),
						}
						if result.RowsAffected > state.affected {
							stage, cause = CommandAffectedLimit, ErrAffectedCapacity
						} else if result.TotalChanges > state.total {
							stage, cause = CommandTotalLimit, ErrTotalChangesCapacity
						}
					}
				}
			}
		}
		if cause == nil {
			cause = bound.Err()
		}
		stage = commandCauseStage(stage, cause)
		if cause != nil {
			// 影响量超过门禁时真实写入可能已发生，必须先移除原事务提交资格，再运行任何日志或宿主诊断。
			connection.Reject()
		}
		// 原窗口许可只消费一次，诊断异常沿原保护defer退出；后续仍按原总预算复验最终交付。
		nativeObserved = true
		state.client.observeNativeCompletion("command", state.slot, state.method, nativeReport)
		bodyReturned = true
		state.observe(stage, cause == nil, result, classifyNativeFailure(nativeReport.FailureCode))
		if cause == nil {
			if late := bound.Err(); late != nil {
				stage, cause = commandCauseStage(stage, late), late
				connection.Reject()
				state.observe(stage, false, CommandResult{}, classifyNativeFailure(nativeReport.FailureCode))
			}
		}
		callbackFailed = cause != nil
		observed = true
		return cause
	})
	if err != nil {
		if !entered || !callbackFailed {
			// 来源自身的门禁与交付失败在原frame内记录，不在其归还责任后追加日志。
			stage = CommandSource
		}
		return CommandResult{}, &CommandError{
			Stage:  stage,
			cause:  err,
			native: classifyNativeFailure(nativeReport.FailureCode),
		}
	}
	return result, nil
}

// commandCauseStage 业务作用：只识别标准取消与名义原生错误类别，避免执行失败因撤权后context取消而降级。
// 参数说明：
// - stage：已经确定的固定执行阶段。
// - cause：原原因，只对本包认可的具体原生类型读取固定Unwrap。
// 返回：保持首要失败或明确的取消/期限阶段，不调用任意宿主错误方法。
func commandCauseStage(stage CommandFailureStage, cause error) CommandFailureStage {
	if execution, ok := cause.(*sqlite.ExecutionError); ok && stage == CommandStatement {
		cause = execution.Unwrap()
	}
	if cause == context.DeadlineExceeded {
		return CommandDeadline
	}
	if cause == context.Canceled {
		return CommandCanceled
	}
	return stage
}

// observe 业务作用：在原受管执行域内记录固定命令终态，拒绝已先撤权，日志不取得新SQL权限。
// 参数说明：
// - stage：本包固定命令阶段，不接受请求动态类别。
// - success：实际执行、结果和当前预算是否完整通过，仍须Source最后复验。
// - result：成功时的独立计数，失败不交付部分业务元数据。
// - failure：本条固定原生数值证据，参数、影响量或外层失败不伪造数据库原因。
// 返回：成功DEBUG、参数/容量/期限WARN、取消DEBUG、执行/结果/异常ERROR及后续恢复INFO，门禁只依附静态命令。
func (s *commandState) observe(stage CommandFailureStage, success bool, result CommandResult, failure NativeFailure) {
	if success {
		mapperLogger.Debug("SQLite Mapper command executed", "operation", "command_executed", "source_id", s.client.identity.OwnerID, "method_slot", s.slot, "rows_affected", result.RowsAffected, "total_changes", result.TotalChanges)
		for index := range s.faults {
			if decision := s.faults[index].Recovery(); decision.Emit {
				mapperLogger.Info("SQLite Mapper subsequent command recovered", "operation", "command_recovered", "source_id", s.client.identity.OwnerID, "method_slot", s.slot, "stage", index, "suppressed", decision.Suppressed)
			}
		}
		return
	}
	level := slog.LevelError
	if stage == CommandCanceled {
		level = slog.LevelDebug
	} else if stage == CommandSource || stage == CommandArguments || stage == CommandAffectedLimit || stage == CommandTotalLimit || stage == CommandDeadline {
		level = slog.LevelWarn
	}
	if stage > CommandInterrupted {
		stage = CommandInterrupted
	}
	if decision := s.faults[stage].Failure(); decision.Emit {
		mapperLogger.Log(context.Background(), level, "SQLite Mapper command rejected", "operation", "command_rejected", "source_id", s.client.identity.OwnerID, "method_slot", s.slot, "stage", stage, "native_failure_code", failure.Code, "native_failure_class", failure.Class.String(), "suppressed", decision.Suppressed)
	}
}

// Error 业务作用：默认命令诊断保持SQL、绑定、文件和原错误材料私有。
// 参数说明: 无。
// 返回：固定摘要，显式Stage表达固定失败阶段。
func (e *CommandError) Error() string {
	return "namapper-sqlite: command failed"
}

// GoString 业务作用：详细格式化同样不展开命令原因。
// 参数说明: 无。
// 返回：固定摘要。
func (e *CommandError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：结构化日志不自动读取原命令错误链。
// 参数说明: 无。
// 返回：固定摘要。
func (e *CommandError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：允许业务显式识别固定命令类别与原事务/执行原因，框架不为诊断遍历宿主链。
// 参数说明: 无。
// 返回：固定失败与原原因；原材料可能敏感，nil接收者为空。
func (e *CommandError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{
		ErrCommandFailed,
		e.cause,
	}
}

// String 业务作用：默认命令展示不展开静态模板、来源或预算对象。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Command) String() string {
	return "namappersqlite.Command"
}

// GoString 业务作用：详细命令格式化保持业务材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Command) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构化命令日志不自动展开模板或原来源。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Command) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
