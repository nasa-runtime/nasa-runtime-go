package nalog

import (
	"context"
	"errors"
	"log/slog"
)

var outputRulesFaults [3][8]EventGate

// outputRulesReason 业务作用：为规则准备、安装和释放保留固定错误类别，避免输出配置原文。
// 参数说明：
// - err：实际失败原因，nil用于异常退出的固定分类。
// 返回：有界索引、原因及级别；取消为INFO，争用、过期、容量和期限为WARN，非法材料或异常为ERROR。
func outputRulesReason(err error) (int, string, Level) {
	switch {
	case err == nil:
		return 7, "abnormal_exit", LevelError
	case errors.Is(err, ErrOutputRulesLimit), errors.Is(err, ErrPatternLimit):
		return 1, "capacity_exhausted", LevelWarn
	case errors.Is(err, context.Canceled):
		return 2, "canceled", LevelInfo
	case errors.Is(err, context.DeadlineExceeded):
		return 3, "deadline_exceeded", LevelWarn
	case errors.Is(err, ErrLogBusy):
		return 4, "transition_busy", LevelWarn
	case errors.Is(err, ErrOutputRulesStale):
		return 5, "stale", LevelWarn
	case errors.Is(err, ErrOutputRulesConsumed):
		return 6, "consumed", LevelWarn
	default:
		return 0, "invalid_configuration", LevelError
	}
}

// observeOutputRulesPhase 业务作用：把规则生命周期失败记录到独立诊断，并只用同阶段成功证据解除故障窗口。
// 参数说明：
// - phase：0准备、1安装、2释放，固定内部阶段。
// - owner：本地候选身份，尚未交付候选时为0。
// - err：正常失败原因，异常时可能为nil。
// - success：是否取得该阶段真实成功证据。
// 返回：同步诊断责任；不经文件队列和级别过滤，不持候选或输出控制锁。
func observeOutputRulesPhase(phase int, owner uint64, err error, success bool) {
	operation := [...]string{"output_rules_prepare", "output_rules_install", "output_rules_release"}[phase]
	if !success {
		index, reason, level := outputRulesReason(err)
		if decision := outputRulesFaults[phase][index].Failure(); decision.Emit {
			_ = Diagnostic(level, "nalog", operation, reason, slog.Uint64("owner_id", owner), slog.Uint64("suppressed", decision.Suppressed), slog.Uint64("event_sequence", decision.Sequence))
		}
		return
	}
	for index := range outputRulesFaults[phase] {
		if decision := outputRulesFaults[phase][index].Recovery(); decision.Emit {
			_ = Diagnostic(LevelInfo, "nalog", operation, "recovered", slog.Uint64("owner_id", owner), slog.Int("category", index), slog.Uint64("suppressed", decision.Suppressed), slog.Uint64("event_sequence", decision.Sequence))
		}
	}
}

// observeOutputRulesPreparation 业务作用：在候选准备完成或拒绝后保留可观察结论，不把材料准备视为运行生效。
// 参数说明：
// - prepared：正常交付的候选，拒绝时为nil。
// - err：准备错误，不读取其原文。
// - normal：是否正常完成调用；panic和Goexit保持原控制流并记录固定异常。
// 返回：同步日志结束后才交付候选，未取得任何文件生命周期权。
func observeOutputRulesPreparation(prepared *PreparedOutputRules, err error, normal bool) {
	if !normal || err != nil || prepared == nil {
		if !normal {
			err = nil
		}
		observeOutputRulesPhase(0, 0, err, false)
		return
	}
	observeOutputRulesPhase(0, prepared.state.OwnerID, nil, true)
	For("nalog").Info("log output rules prepared", "operation", "output_rules_prepared", "owner_id", prepared.state.OwnerID)
}

// observeOutputRulesRelease 业务作用：在发布门禁之外记录已完成安装或候选放弃，慢输出仍属于当前Release责任。
// 参数说明：
// - state：本次释放开始前冻结的安装事实，不包含配置材料。
// 返回：安装失败按固定来源限频；成功或放弃为INFO，释放不会关闭当前文件或撤销已生效规则。
func observeOutputRulesRelease(state OutputRulesState) {
	if state.Installed {
		observeOutputRulesPhase(1, state.OwnerID, nil, true)
	} else if state.Err != nil {
		observeOutputRulesPhase(1, state.OwnerID, state.Err, false)
	}
	observeOutputRulesPhase(2, state.OwnerID, nil, true)
	operation := "output_rules_discard"
	if state.Installed {
		operation = "output_rules_installed"
	}
	For("nalog").Info("log output rules candidate released", "operation", operation, "owner_id", state.OwnerID, "installed", state.Installed)
}

// String 业务作用：阻止普通格式化展开规则、旧输出或writer引用。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *PreparedOutputRules) String() string {
	return "nalog.PreparedOutputRules{}"
}

// GoString 业务作用：保持详细格式化的规则材料保护。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *PreparedOutputRules) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志递归读取候选内部规则和输出引用。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *PreparedOutputRules) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
