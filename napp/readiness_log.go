package napp

import "nasa/nalog"

var readinessPlanFault nalog.EventGate

// observeReadinessPlan 业务作用：有限记录目录构造和绑定拒绝，不输出业务身份或配置正文。
// 参数说明：
// - err：构造或绑定结果，仅判断是否失败。
// 返回：拒绝ERROR、恢复INFO，重复失败合并；不初始化或关闭日志系统。
func observeReadinessPlan(err error) {
	if err != nil {
		if decision := readinessPlanFault.Failure(); decision.Emit {
			applicationLogger.Error("readiness plan rejected", "operation", "readiness_plan_reject", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := readinessPlanFault.Recovery(); decision.Emit {
		applicationLogger.Info("readiness plan recovered", "operation", "readiness_plan_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeReadinessCall 业务作用：有限记录固定目录的句柄查找或观测拒绝及恢复，不按输入名称创建状态。
// 参数说明：
// - registry：提供固定进程内身份的目录。
// - gate：目录持有的固定事件门禁。
// - operation：由调用点提供的固定入口名。
// - err：只判断是否拒绝，不检查错误正文。
// 返回：拒绝WARN、恢复INFO；只在目录锁释放后调用。
func observeReadinessCall(registry *ReadinessRegistry, gate *nalog.EventGate, operation string, err error) {
	if err != nil {
		if decision := gate.Failure(); decision.Emit {
			applicationLogger.Warn("readiness call rejected", "operation", operation, "registry_id", registry.id, "result", "rejected", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := gate.Recovery(); decision.Emit {
		applicationLogger.Info("readiness call recovered", "operation", operation, "registry_id", registry.id, "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeDependencyState 业务作用：在证据已经发布后输出依赖状态的有界事件，不让日志阻塞延后保护状态。
// 参数说明：
// - registry：固定目录身份。
// - index：冻结排序下的贡献项序号。
// - revision：已发布的饱和诊断序号，仅用于解释并发日志。
// - state：本次发布后有效状态。
// - reason：固定原因枚举。
// - decision：与状态发布同锁取得的日志裁决。
// 返回：就绪及恢复INFO，降级或不就绪WARN；不持目录锁，不输出名字或原始错误。
func observeDependencyState(registry *ReadinessRegistry, index int, revision uint64, state DependencyState, reason ReadinessReason, decision nalog.EventDecision) {
	if !decision.Emit {
		return
	}
	if state == DependencyReady {
		applicationLogger.Info("dependency ready", "operation", "readiness_state", "registry_id", registry.id, "dependency_id", index+1, "revision", revision, "state", uint8(state), "reason", uint8(reason), "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	} else {
		applicationLogger.Warn("dependency not fully ready", "operation", "readiness_state", "registry_id", registry.id, "dependency_id", index+1, "revision", revision, "state", uint8(state), "reason", uint8(reason), "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeReadinessAdmission 业务作用：在所有准入锁释放后记录业务资格拒绝与恢复，不把业务动作的错误误判为健康失败。
// 参数说明：
// - application：持有固定准入事件门禁的应用。
// - accepted：是否确实进入受理动作，进入后即使动作失败也不归类为健康拒绝。
// - err：未受理时的固定拒绝原因，不读取错误文本。
// 返回：拒绝WARN、恢复INFO，日志责任包含在当前Admit调用内。
func observeReadinessAdmission(application *Application, accepted bool, err error) {
	if !accepted {
		if decision := application.readinessFault.Failure(); decision.Emit {
			reason := "lifecycle"
			if err == ErrDependenciesNotReady {
				reason = "dependencies"
			}
			application.logger.Warn("application admission rejected", "operation", "readiness_admission_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := application.readinessFault.Recovery(); decision.Emit {
		application.logger.Info("application admission recovered", "operation", "readiness_admission_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
