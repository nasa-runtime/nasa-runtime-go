package natx

import "nasa/nalog"

var (
	transactionLogger = nalog.For("natx")
	commitFaults      [2]nalog.EventGate
)

// observeCommitFailure 业务作用：在物理COMMIT裁决后保留固定失败分类，不输出SQL、连接或原错误。
// 参数说明：
// - outcome：已确定的Rejected或仍不确定的Unknown。
// 返回：固定两类门禁有限ERROR，真实日志退出前原事务仍保留调用和连接回收责任。
func observeCommitFailure(outcome CommitOutcome) {
	index := 0
	if outcome == CommitRejected {
		index = 1
	}
	if decision := commitFaults[index].Failure(); decision.Emit {
		transactionLogger.Error("SQL commit failed", "operation", "commit_failure", "outcome", outcome, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeCommitSuccess 业务作用：在提交、连接归还及通知实际结束后观察成功，不把日志作为提交证据。
// 参数说明: 无。
// 返回：后续成功按固定类别恢复观察INFO，不改写旧Unknown；常规成功DEBUG，异常不撤销提交或重跑通知。
func observeCommitSuccess() {
	for index := range commitFaults {
		if decision := commitFaults[index].Recovery(); decision.Emit {
			transactionLogger.Info("SQL commit confirmed after failure", "operation", "commit_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	transactionLogger.Debug("SQL transaction completed", "operation", "transaction_complete")
}
