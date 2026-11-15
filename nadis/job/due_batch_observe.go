package job

import "context"

// observeDueBatch 业务作用：按封闭类别记录批量回执和逐项拒绝，保留部分成功事实且不把脚本串行性当作回滚承诺。
// 参数说明：
// - result：完整已知同序回执，未知时为零值。
// - err：固定调用结局，不展开业务身份、时间、消息或底层错误。
// 返回：每调用每拒绝类别最多一次gate记录，完整回执输出有界计数；取消不升级ERROR，恢复只说明该类回执重新可解释。
func (s *runtimeProfileState) observeDueBatch(result DueBatchResult, err error) {
	if err == ErrLayoutContext {
		return
	}
	var failures [9]bool
	created, adopted, skipped, rejected := 0, 0, 0, 0
	if err != nil && err != ErrDueBatchRejected {
		failures[0] = true
		s.observeDueBatchFailure(0)
		return
	}
	for _, item := range result.Items {
		switch item.Code {
		case DueFireCreated:
			created++
		case DueFireAdopted:
			adopted++
		case DueFireSkipped:
			skipped++
		default:
			rejected++
			index, _, _ := dueFireFailure(item.Code)
			if !failures[index] {
				failures[index] = true
				s.observeDueBatchFailure(item.Code)
			}
		}
	}
	for index := range s.batchFire {
		if !failures[index] {
			if decision := s.batchFire[index].Recovery(); decision.Emit {
				jobLogger.Info(
					"RedisJob due batch receipt recovered",
					"source_id", s.layout.source.id,
					"layout_id", s.layout.id,
					"operation", "fire_due_batch",
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
	}
	jobLogger.Info(
		"RedisJob due batch receipt confirmed",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "fire_due_batch",
		"created", created,
		"adopted", adopted,
		"skipped", skipped,
		"rejected", rejected,
	)
}

// observeDueBatchFailure 业务作用：使用固定九类来源gate记录批量拒绝，避免任意任务名或错误正文扩展日志状态。
// 参数说明：
// - code：完整拒绝类别或代表未知写入的零值。
// 返回：按严重级别限频写入一条事件，保留抑制数且不隐含任何补偿动作。
func (s *runtimeProfileState) observeDueBatchFailure(code DueFireCode) {
	index, reason, level := dueFireFailure(code)
	if decision := s.batchFire[index].Failure(); decision.Emit {
		jobLogger.Log(
			context.Background(), level, "RedisJob due batch refused",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fire_due_batch",
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
