package namappersqlite

import (
	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

// observeNativeCompletion 业务作用：在原Source责任内一次处理实际原生窗口的可选通知及慢日志，不把映射时间或结果解释为数据库事实。
// 参数说明：
// - kind：本包固定query、stream或command类别。
// - slot：原静态方法槽位，不按请求分配状态。
// - method：已经绑定原目录的方法身份。
// - report：本条原生执行及全部原生defer退出后的独立事实。
// 返回：只尝试固定队列和慢日志；已知失败须由调用方先Reject，通知拒绝不改变SQL或异常展开。
func (s *clientState) observeNativeCompletion(kind string, slot int, method core.MapperMethod, report sqlite.StatementReport) {
	if s.alerts != nil {
		if outcome, valid := nativeAlertOutcome(report); valid {
			// 短锁入队先于可能阻塞或异常的日志，单次许可由原回调标志保留；这里不调用渠道或转移来源责任。
			_, _ = s.alerts.TryNotify(method, outcome, report.NativeDuration)
		}
	}
	s.observeNativeSlow(kind, slot, report)
}

// nativeAlertOutcome 业务作用：把同次原生终态与有限失败证据映射到共享通知类别，不从最终Mapper阶段或宿主错误链猜测。
// 参数说明：
// - report：实际原生窗口已经保留的终态、完整时长与首个数值失败码。
// 返回：只有实际尝试及合法终态才有通知资格；零码Error仍是执行失败，原生成功后的外层拒绝不改写为数据库错误。
func nativeAlertOutcome(report sqlite.StatementReport) (core.MapperDatabaseOutcome, bool) {
	// 未进入prepare不产生数据库通知，异常或缺少证据不能伪造一次成功尝试。
	if !report.Attempted || report.NativeDuration < 0 {
		return 0, false
	}
	switch report.Outcome {
	case sqlite.StatementOK:
		return core.MapperDatabaseOK, true
	case sqlite.StatementCancelled:
		return core.MapperDatabaseCancelled, true
	case sqlite.StatementPanic:
		return core.MapperDatabasePanic, true
	case sqlite.StatementError:
		outcome := core.MapperDatabaseError
		switch classifyNativeFailure(report.FailureCode).Class {
		case NativeFailureConstraint:
			outcome = core.MapperDatabaseConstraint
		case NativeFailureAuthority:
			outcome = core.MapperDatabaseConfiguration
		case NativeFailureStorage:
			outcome = core.MapperDatabaseIO
		case NativeFailureBindings:
			outcome = core.MapperDatabaseInvalidArgument
		case NativeFailureSchema:
			outcome = core.MapperDatabaseSchema
		case NativeFailureProtocol:
			outcome = core.MapperDatabaseProtocol
		case NativeFailureCapacity, NativeFailureOther:
			outcome = core.MapperDatabaseOther
		}
		return outcome, true
	default:
		return 0, false
	}
}

// Alerts 业务作用：独立读取原方法通知政策的匹配、冷却与实际入队事实，不取得Source或渠道执行权限。
// 参数说明: 无。
// 返回：配置时返回原政策快照及true；未配置返回nil及false，零值client拒绝，显式共享政策的client共享冷却与累计。
func (c *Client) Alerts() ([]core.MapperAlertSnapshot, bool, error) {
	if c == nil || c.state == nil {
		return nil, false, ErrInvalid
	}
	if c.state.alerts == nil {
		return nil, false, nil
	}
	facts, err := c.state.alerts.Snapshot()
	return facts, true, err
}
