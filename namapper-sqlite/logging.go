package namappersqlite

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var mapperLogger = nalog.For("namapper-sqlite")
var preparationFault nalog.EventGate

// observePreparation 业务作用：用固定门禁保留声明拒绝与后续恢复，不按方法名、SQL或文件创建日志状态。
// 参数说明：
// - success：原完整来源或查询声明是否已经成立。
// 返回：拒绝有限WARN，后续完整声明恢复INFO，不展开宿主材料或管理全局日志生命周期。
func observePreparation(success bool) {
	if success {
		if decision := preparationFault.Recovery(); decision.Emit {
			mapperLogger.Info("SQLite Mapper subsequent declaration accepted", "operation", "declaration_recovered", "suppressed", decision.Suppressed)
		}
		return
	}
	if decision := preparationFault.Failure(); decision.Emit {
		mapperLogger.Warn("SQLite Mapper declaration rejected", "operation", "declaration_rejected", "suppressed", decision.Suppressed)
	}
}

// observe 业务作用：在原执行域内记录固定映射阶段，错误已经撤权，默认不访问Error、Is或Unwrap。
// 参数说明：
// - stage：本包封闭阶段，不接受请求动态类别。
// - success：SQL、映射及当前总预算是否已经成立，仍须Source最终复验。
// - rows：成功映射行数，失败不报告部分结果。
// - failure：本条报告直接保留的固定原生证据，零值表示没有明确码，不遍历任何宿主原因。
// 返回：成功DEBUG，参数/未命中/来源/期限/影响量WARN、取消DEBUG、执行/映射/消费/异常ERROR与后续恢复INFO；状态限于原静态查询。
func (s *queryState[T]) observe(stage FailureStage, success bool, rows int, failure NativeFailure) {
	if success {
		mapperLogger.Debug("SQLite Mapper query mapped", "operation", "query_mapped", "source_id", s.client.identity.OwnerID, "method_slot", s.slot, "rows", rows)
		for index := range s.faults {
			if decision := s.faults[index].Recovery(); decision.Emit {
				mapperLogger.Info("SQLite Mapper subsequent query recovered", "operation", "query_recovered", "source_id", s.client.identity.OwnerID, "method_slot", s.slot, "stage", index, "suppressed", decision.Suppressed)
			}
		}
		return
	}
	level := slog.LevelError
	if stage == StageContext {
		level = slog.LevelDebug
	} else if stage == StageArguments || stage == StageNotFound || stage == StageSource || stage == StageDeadline || stage == StageAffectedLimit || stage == StageTotalLimit || stage == StageCacheResult || stage == StageCacheStale {
		level = slog.LevelWarn
	}
	if stage > StageCacheStale {
		stage = StageInterrupted
	}
	if decision := s.faults[stage].Failure(); decision.Emit {
		mapperLogger.Log(context.Background(), level, "SQLite Mapper query rejected", "operation", "query_rejected", "source_id", s.client.identity.OwnerID, "method_slot", s.slot, "stage", stage, "native_failure_code", failure.Code, "native_failure_class", failure.Class.String(), "suppressed", decision.Suppressed)
	}
}
