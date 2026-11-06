package nalog

import (
	"context"
	"errors"
	"log/slog"
)

var logCandidateFaults [3][10]EventGate

// logCandidateReason 业务作用：把候选准备、安装和回收失败映射为固定诊断类别，排除路径及错误正文。
// 参数说明：
// - err：正常失败原因，nil表示异常退出。
// 返回：固定索引、原因和级别；取消INFO，容量、过期、争用和期限WARN，文件回收及其它失败ERROR。
func logCandidateReason(err error) (int, string, Level) {
	switch {
	case err == nil:
		return 9, "abnormal_exit", LevelError
	case errors.Is(err, ErrLogCandidateLimit), errors.Is(err, ErrPatternLimit):
		return 1, "capacity_exhausted", LevelWarn
	case errors.Is(err, context.Canceled):
		return 2, "canceled", LevelInfo
	case errors.Is(err, context.DeadlineExceeded):
		return 3, "deadline_exceeded", LevelWarn
	case errors.Is(err, ErrLogBusy):
		return 4, "transition_busy", LevelWarn
	case errors.Is(err, ErrLogCandidateStale):
		return 5, "stale", LevelWarn
	case errors.Is(err, ErrLogCandidateConsumed):
		return 6, "consumed", LevelWarn
	case errors.Is(err, ErrLogClosed):
		return 7, "closed", LevelWarn
	case errors.Is(err, ErrLogRetirement):
		return 8, "retirement_failed", LevelError
	default:
		return 0, "preparation_failed", LevelError
	}
}

// observeLogCandidatePhase 业务作用：在控制锁外观察候选的固定阶段故障，只用同阶段成功证据解除限频窗口。
// 参数说明：
// - phase：0准备、1安装、2释放。
// - owner：进程内候选身份，尚未交付候选时可为0。
// - err：只用于固定分类的错误，不读取正文。
// - success：该阶段是否真正成功。
// 返回：同步独立诊断责任，不受新的事件过滤规则影响。
func observeLogCandidatePhase(phase int, owner uint64, err error, success bool) {
	operation := [...]string{"log_candidate_prepare", "log_candidate_install", "log_candidate_release"}[phase]
	if !success {
		index, reason, level := logCandidateReason(err)
		if decision := logCandidateFaults[phase][index].Failure(); decision.Emit {
			_ = Diagnostic(level, "nalog", operation, reason, slog.Uint64("owner_id", owner), slog.Uint64("suppressed", decision.Suppressed), slog.Uint64("event_sequence", decision.Sequence))
		}
		return
	}
	for index := range logCandidateFaults[phase] {
		if decision := logCandidateFaults[phase][index].Recovery(); decision.Emit {
			_ = Diagnostic(LevelInfo, "nalog", operation, "recovered", slog.Uint64("owner_id", owner), slog.Int("category", index), slog.Uint64("suppressed", decision.Suppressed), slog.Uint64("event_sequence", decision.Sequence))
		}
	}
}

// observeLogCandidatePreparation 业务作用：区分候选资源准备和运行安装，真实日志结束后才能交付资源责任。
// 参数说明：
// - prepared：成功候选，拒绝时nil。
// - err：正常准备错误。
// - normal：调用是否正常到达交付或拒绝边界。
// 返回：成功准备INFO、失败有限诊断，panic和Goexit保持原控制流。
func observeLogCandidatePreparation(prepared *PreparedLogConfig, err error, normal bool) {
	if !normal || err != nil || prepared == nil {
		if !normal {
			err = nil
		}
		observeLogCandidatePhase(0, 0, err, false)
		return
	}
	observeLogCandidatePhase(0, prepared.state.OwnerID, nil, true)
	For("nalog").Info("log configuration prepared", "operation", "log_candidate_prepared", "owner_id", prepared.state.OwnerID)
}

// observeLogCandidateRelease 业务作用：在应用发布锁外记录真实安装结论与回收责任，等待失败不冒充释放完成。
// 参数说明：
// - state：当前释放调用的有限安装和失败事实。
// - err：本次实际等待结果，不读取其正文。
// - normal：调用是否正常返回。
// - completed：旧文件或未安装文件是否全部真实退出。
// 返回：未结束保留有限失败诊断；完成时记录安装及回收事件，历史回收失败不会被幂等成功抹除。
func observeLogCandidateRelease(state LogCandidateState, err error, normal, completed bool) {
	if !normal {
		observeLogCandidatePhase(2, state.OwnerID, nil, false)
		return
	}
	if err != nil {
		observeLogCandidatePhase(2, state.OwnerID, err, false)
	} else if completed {
		observeLogCandidatePhase(2, state.OwnerID, nil, true)
	}
	if !completed {
		return
	}
	if state.Installed {
		observeLogCandidatePhase(1, state.OwnerID, nil, true)
	} else if state.InstallErr != nil {
		observeLogCandidatePhase(1, state.OwnerID, state.InstallErr, false)
	}
	For("nalog").Info("log candidate retirement completed", "operation", "log_candidate_released", "owner_id", state.OwnerID, "installed", state.Installed, "retirement_failed", state.RetirementErr != nil)
}

// String 业务作用：阻止普通格式化展开文件路径、配置和旧资源引用。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *PreparedLogConfig) String() string {
	return "nalog.PreparedLogConfig{}"
}

// GoString 业务作用：保持详细格式化的材料保护边界。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *PreparedLogConfig) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志递归输出候选内部材料。
// 参数说明: 无。
// 返回：固定类型标识。
func (p *PreparedLogConfig) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
