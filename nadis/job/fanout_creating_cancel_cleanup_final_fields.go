package job

import (
	"encoding/hex"
	"strconv"
)

// fanoutCreatingCleanupFinalFields 业务作用：由原私有创建取消及已知标记派生最终49字段控制根，保留真实物理计数、独立缺席和原账本来源。
// 参数说明：
// - plan：同来源、完整配置及真实标记下的原创建取消计划；调用者须先取得Source额度以覆盖原快照摘要计算。
// 返回：固定控制模板；首次开始与最终完成时刻留待同次实际桶动作填写。纯规划不访问Redis、读取时钟、删除记录或开放其它取消域重入。
func (s *runtimeProfileState) fanoutCreatingCleanupFinalFields(plan *fanoutCreatingCancelCleanupPlanState) (map[string]string, error) {
	if plan == nil || plan.cleanup == nil || plan.cleanup.reconciled == nil || plan.proof == nil || plan.proof.publication == nil || plan.proof.publication.batch == nil {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	b := fanoutCancelCleanupBeginning(plan.cleanup.reconciled)
	if b == nil {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	_, rootArgs, err := s.fanoutRootPreparePlan(b.prepared)
	if err != nil {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	args := s.fanoutBeginArguments(b, rootArgs[17].(string))
	v, batch := plan.cleanup.description, plan.proof.publication.batch.description
	ack := v.Confirmation
	runtimeDigest := framedJobDigest("fanout_cleanup_runtime", s.description.Fingerprint)
	fields := map[string]string{
		"cancelFinalizationKind":          "CREATING",
		"creatingCancelLedgerDigest":      plan.proof.ledger,
		"creatingCancelBatchSize":         strconv.FormatInt(int64(plan.proof.batchSize), 10),
		"creatingCancelBatchCount":        strconv.Itoa(len(plan.proof.actions)),
		"creatingCancelledAbsentCount":    strconv.FormatInt(int64(plan.proof.absent), 10),
		"state":                           "CLEANED",
		"protocolVersion":                 strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		"beginIntentDigest":               args[17].(string),
		"rootPrepareIntentDigest":         args[19].(string),
		"createDeadlineAt":                args[18].(string),
		"createdShardCount":               strconv.FormatInt(int64(batch.CreatedShardCount), 10),
		"deliveryCursor":                  strconv.FormatInt(int64(batch.Root.DeliveryCursor), 10),
		"successCount":                    strconv.FormatInt(int64(batch.SuccessCount), 10),
		"failedCount":                     strconv.FormatInt(int64(batch.FailedCount), 10),
		"deadCount":                       strconv.FormatInt(int64(batch.DeadCount), 10),
		"skippedCount":                    strconv.FormatInt(int64(batch.SkippedCount), 10),
		"cancelledCount":                  strconv.FormatInt(int64(batch.CancelledCount), 10),
		"cancelCursor":                    "0",
		"cancelReason":                    batch.Root.CancelReason,
		"finishedAt":                      strconv.FormatInt(plan.cleanup.reconciled.description.FinalizationFinishedAt, 10),
		"expireAt":                        strconv.FormatInt(ack.ExpireAt, 10),
		"cleanupCursor":                   strconv.FormatInt(int64(v.ShardTotal), 10),
		"reconciliationIntentDigest":      v.ReconciliationIntentDigest,
		"reconciliationStartedAt":         strconv.FormatInt(ack.ReconciledAt, 10),
		"reconciliationRootObservedAt":    strconv.FormatInt(ack.RootObservedAt, 10),
		"reconciliationRootHandoffDigest": ack.RootHandoffDigest,
		"reconciliationProofWindowMillis": strconv.FormatInt(ack.ProofWindowMillis, 10),
		"reconciledAt":                    strconv.FormatInt(ack.ReconciledAt, 10),
		"reconciliationCompletedDigest":   ack.EvidenceDigest,
		"reconciliationCompletedAt":       strconv.FormatInt(ack.ReconciledAt, 10),
		"cleanupIntentDigest":             plan.intent,
		"cleanupStartedAt":                "0",
		"cleanupCompletedAt":              "0",
		"cleanupAttemptToken":             strconv.FormatInt(b.prepared.description.AttemptToken, 10),
		"cleanupRuntimeDigest":            hex.EncodeToString(runtimeDigest[:]),
	}
	contract := [...]string{
		"fanoutId",
		"rootRunId",
		"rootAttempt",
		"snapshotId",
		"snapshotPayload",
		"workerName",
		"contractRevision",
		"schemaId",
		"wireCodec",
		"shardTotal",
		"fanoutReceiptTimeoutMs",
		"fanoutReceiptMaxRetries",
		"failurePolicy",
		"createTimeoutMs",
		"rootJobName",
		"rootScheduleShard",
		"schedulerQualifier",
	}
	for index, name := range contract {
		if index != 3 && index != 4 && index != 13 {
			fields[name] = args[index].(string)
		}
	}
	return fields, nil
}
