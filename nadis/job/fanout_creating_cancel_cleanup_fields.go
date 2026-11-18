package job

import (
	"sort"
	"strconv"
)

const creatingCleanupMaximumRootFields = 6144

// fanoutCreatingCleanupRootCandidates 业务作用：沿真实原Add批次和创建取消动作限定全部合法根字段，未知字段名不能扩大当前读取工作。
// 参数说明：
// - plan：具有完整原计划及独立缺席覆盖的私有清理计划。
// 返回：最多6144个严格排序的候选；原批次或动作范围不成立拒绝。实际读取仍须HSTRLEN先限界、再HGET并核对完整HLEN，不枚举未知正文或放宽其它取消域额度。
func fanoutCreatingCleanupRootCandidates(plan *fanoutCreatingCancelCleanupPlanState) ([]string, error) {
	if plan == nil || plan.proof == nil || plan.proof.publication == nil || plan.proof.publication.plan == nil ||
		len(plan.proof.publication.plan.batches) < 1 || len(plan.proof.publication.plan.batches) > 1024 ||
		len(plan.proof.actions) < 1 || len(plan.proof.actions) > 1024 {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	fields := fanoutCleanupBaseRootCandidates()
	fields = append(fields,
		"cancelFinalizationKind",
		"creatingCancelLedgerDigest",
		"creatingCancelBatchSize",
		"creatingCancelBatchCount",
		"creatingCancelledAbsentCount",
		"cleanupOwnershipDigest",
	)
	for index := range plan.proof.publication.plan.batches {
		fields = append(fields, "shardBatch:"+strconv.Itoa(index))
	}
	for index := range plan.proof.actions {
		prefix := "creatingCancelBatch:" + strconv.Itoa(index)
		fields = append(fields,
			prefix+":pendingDigest",
			prefix+":startedAt",
			prefix+":completedProof",
			prefix+":completedDigest",
		)
	}
	if len(fields) > creatingCleanupMaximumRootFields {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	sort.Strings(fields)
	return fields, nil
}
