package hystrix

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"

	"nasa/nalog"
)

var commandSequence atomic.Uint64
var commandLogger = nalog.For("hystrix")

// ErrExecutionExited 表示正文通过 Goexit 等方式退出，未提供正常返回结果。
var ErrExecutionExited = errors.New("hystrix: execution exited without returning")

var errHTTPFailure = errors.New("hystrix: HTTP execution returned server error")

// observeCreated 业务作用：在命令目录锁外记录隔离域的生效容量与等待配置。
// 参数说明: 无。
// 返回：无返回值；不展开名称、分组、路由或自定义响应正文。
func (c *Command) observeCreated() {
	c.logger.Info("command created", "operation", "create", "capacity", c.maxConcurrent, "timeout_ms", c.timeout.Milliseconds())
}

// observeExecution 业务作用：记录真实正文的分类失败、迟到终态和后续正常执行观察。
// 参数说明：
// - err：实际执行结果，不自动记录错误或 panic 正文。
// - late：正文结束时原请求 context 是否已经取消或到期，不证明外部效果被撤销。
// - source：通用函数或 HTTP 的固定执行入口。
// - callID：本命令中受理调用的本地序号。
// 返回：无返回值；固定类别限频，恢复只表示后续调用成功，不重放先前业务。
func (c *Command) observeExecution(err error, late bool, source string, callID uint64) {
	if err == nil {
		for index, reason := range []string{"execution_failed", "task_panicked", "execution_exited", "canceled", "deadline_exceeded"} {
			if decision := c.failures[index].Recovery(); decision.Emit {
				c.logger.Info("command observed successful execution", "operation", "execution_complete", "source", source, "call_id", callID, "reason", reason, "result", "healthy_execution", "late", late, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		if late {
			c.logger.Info("command execution completed after cancellation", "operation", "execution_complete", "source", source, "call_id", callID, "late", true, "result", "completed")
		}
		return
	}
	index, reason, level := 0, "execution_failed", nalog.LevelError
	var panicError *PanicError
	switch {
	case errors.As(err, &panicError):
		index, reason = 1, "task_panicked"
	case errors.Is(err, ErrExecutionExited):
		index, reason = 2, "execution_exited"
	case errors.Is(err, context.Canceled):
		index, reason, level = 3, "canceled", nalog.LevelInfo
	case errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 4, "deadline_exceeded", nalog.LevelWarn
	}
	if decision := c.failures[index].Failure(); decision.Emit {
		c.logger.Log(context.Background(), slog.Level(level), "command execution failed", "operation", "execution_complete", "source", source, "call_id", callID, "reason", reason, "late", late, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeWaitRecovery 业务作用：在调用方实际选中成功结果后记录等待恢复，避免日志延迟导致提前宣称恢复。
// 参数说明：
// - callID：已被调用方观察为成功的本地调用序号。
// 返回：无返回值；只清除等待故障窗口，不改变其它在途正文或失败事实。
func (c *Command) observeWaitRecovery(callID uint64) {
	for index := range c.waitFault {
		if decision := c.waitFault[index].Recovery(); decision.Emit {
			c.logger.Info("command caller observed successful completion", "operation", "response_wait", "call_id", callID, "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// observeHTTPExecution 业务作用：将真实 handler 状态纳入执行失败事件，不记录请求或响应正文。
// 参数说明：
// - status：handler 实际生成的 HTTP 状态。
// - late：handler 结束时请求 context 是否已经取消或到期。
// - callID：本命令中受理请求的本地序号。
// 返回：5xx 为失败；其它状态表示本隔离层观察到正常返回，不代表业务事务成功。
func (c *Command) observeHTTPExecution(status int, late bool, callID uint64) {
	var err error
	if status >= 500 {
		err = errHTTPFailure
	}
	c.observeExecution(err, late, "http", callID)
}

// observeWait 业务作用：记录调用方的等待结束，不把它当作实际执行已经退出。
// 参数说明：
// - err：context 的取消或期限错误。
// - phase：准入前或响应等待中的固定阶段。
// - callID：受理调用的本地序号；零表示尚未受理。
// 返回：期限耗尽 WARN、主动取消 INFO；重复事件限频，实际并发仍由正文持有。
func (c *Command) observeWait(err error, phase string, callID uint64) {
	level, reason, index := nalog.LevelInfo, "canceled", 0
	if errors.Is(err, context.DeadlineExceeded) {
		level, reason, index = nalog.LevelWarn, "deadline_exceeded", 1
	}
	if decision := c.waitFault[index].Failure(); decision.Emit {
		c.logger.Log(context.Background(), slog.Level(level), "command response wait ended", "operation", "response_wait", "call_id", callID, "phase", phase, "reason", reason, "active", c.concurrent.Load(), "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
