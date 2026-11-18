package job

import (
	"sort"
	"strconv"
)

// fanoutPhysicalCleanupRootCandidates 业务作用：限定完整根控制见证的有限字段集合，未知或异常超长字段名不能迫使清理入口读取整个HASH。
// 参数说明：
// - plan：已确认完整配置的原全物理计划，原投递批量限定合法shardBatch字段数量。
// 返回：严格排序的固定字段及原批次证据名；非法来源或范围拒绝。实际读取须逐项先HSTRLEN、再HGET，并用已知字段存在数对齐HLEN，不能改用HKEYS或HGETALL获取未知正文。
func fanoutPhysicalCleanupRootCandidates(plan *fanoutPhysicalCancelCleanupPlanState) ([]string, error) {
	if plan == nil || plan.proof == nil || plan.proof.batch == nil {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	total := plan.proof.batch.description.Root.ShardTotal
	size := plan.proof.batch.config.FanoutDeliveryBatchSize
	if total < 1 || total > 1024 || size < 1 || size > 1024 {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	fields := []string{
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
		"protocolVersion",
		"beginIntentDigest",
		"rootPrepareIntentDigest",
		"state",
		"createdAt",
		"createDeadlineAt",
		"nextWatchAt",
		"createdShardCount",
		"deliveryCursor",
		"capabilityCursor",
		"successCount",
		"failedCount",
		"deadCount",
		"skippedCount",
		"cancelledCount",
		"shardPlanDigest",
		"shardPlanBatchSize",
		"shardPlanBatchCount",
		"shardPlanPayloadBytes",
		"commitIntentDigest",
		"commitPreparedAt",
		"committedAt",
		"commitEventId",
		"cancelReason",
		"cancelCursor",
		"cancelIntentDigest",
		"cancelProtectedAt",
		"cancelActionRevision",
		"cancelActionPendingDigest",
		"cancelActionCompletedDigest",
		"cancelActionStartedAt",
		"cancelActionCompletedAt",
		"cancelActionStart",
		"cancelActionCount",
		"cancelActionNextCursor",
		"cancelActionNextWatchAt",
		"cancelActionCancelled",
		"cancelActionSignalled",
		"cancelFinalizationIntentDigest",
		"cancelFinalizationStartedAt",
		"cancelFinalizationCompletedDigest",
		"cancelFinalizationCompletedAt",
		"cancelFinalizationEventId",
		"finishedAt",
		"expireAt",
		"reconciliationIntentDigest",
		"reconciliationStartedAt",
		"reconciliationRootObservedAt",
		"reconciliationRootHandoffDigest",
		"reconciliationProofWindowMillis",
		"reconciledAt",
		"reconciliationCompletedDigest",
		"reconciliationCompletedAt",
		"cleanupIntentDigest",
		"cleanupStartedAt",
		"cleanupCompletedAt",
		"cleanupAttemptToken",
		"cleanupRuntimeDigest",
		"cleanupProofDigest",
		"cleanupCursor",
		"cleanupBatchIndex",
		"cleanupBatchStart",
		"cleanupBatchCount",
		"cleanupBatchPendingDigest",
		"cleanupBatchCompletedDigest",
		"cleanupBatchCompletedAt",
	}
	count := (total-1)/size + 1
	for index := int32(0); index < count; index++ {
		fields = append(fields, "shardBatch:"+strconv.FormatInt(int64(index), 10))
	}
	sort.Strings(fields)
	return fields, nil
}
