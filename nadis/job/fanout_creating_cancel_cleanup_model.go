package job

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
)

var ErrFanoutCreatingCancelCleanupUnknown = errors.New("nadis/job: original creating cancellation cleanup outcome unknown")

type FanoutCreatingCancelCleanupBatchResultDescription struct {
	Code              FanoutCancelCleanupCode
	RefusalCode       FanoutCancelReconciliationCode `json:"RefusalCode,omitempty"`
	PlanIntentDigest  string
	BatchIntentDigest string
	Index             int32
	Start             int32
	Count             int32
	PhysicalCount     int32
	AbsentCount       int32
	NextCursor        int32
	ShardTotal        int32
	StartedAt         int64
	BatchCompletedAt  int64
	ExpireAt          int64
	RedisNow          int64
	Completed         bool
}

type FanoutCreatingCancelCleanupBatchResult struct {
	description *FanoutCreatingCancelCleanupBatchResultDescription
	confirmed   *fanoutCreatingCleanupBatchConfirmation
}

type fanoutCreatingCleanupBatchConfirmation struct {
	plan            *fanoutCreatingCancelCleanupPlanState
	batch           FanoutCreatingCancelCleanupBatchRequestDescription
	rootDigest      string
	rootFields      []fanoutCleanupRootField
	ownership       []string
	ownershipDigest string
}

// Description 业务作用：交付本批全序进度与分别保留的物理和独立缺席分类，不让公开确认恢复私有推进权。
// 参数说明: 无。
// 返回：完整标量副本或空句柄错误；当前后批仍须同计划真实前批及完整控制复验，成功不清除旧Unknown。
func (r *FanoutCreatingCancelCleanupBatchResult) Description() (FanoutCreatingCancelCleanupBatchResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCreatingCancelCleanupBatchResultDescription{}, ErrFanoutCancelCleanupRead
	}
	return *r.description, nil
}

// parseCreatingCleanupOwnership 业务作用：冻结首批当前已证明的逐成员创建取消归属，前缀删除后仍保留原Cancelled与AlreadyCancelled的责任分布。
// 参数说明：
// - raw：完整回执中的规范零一向量；最终完整结束时必须为空。
// - rawDigest：同次向量的规范JSON摘要；完整结束时必须为空。
// - plan：真实独立创建计划，限定全部原成员分类与逐Action范围和计数。
// - completed：全部原成员是否已退出，完整结束不再授予下一范围推进权。
// 返回：独立私有向量及true；形状、分类、原动作计数或摘要不同返回false，不猜测归属、读取时钟、访问Redis或授予部分确认。
func parseCreatingCleanupOwnership(raw, rawDigest any, plan *fanoutCreatingCancelCleanupPlanState, completed bool) ([]string, bool) {
	rows, ok := raw.([]any)
	digest, digestOK := rawDigest.(string)
	if !ok || !digestOK || plan == nil || plan.cleanup == nil || plan.proof == nil {
		return nil, false
	}
	if completed {
		if len(rows) != 0 || digest != "" {
			return nil, false
		}
		return []string{}, true
	}
	if len(plan.members) < 1 || len(plan.proof.actions) < 1 || len(rows) != len(plan.members) || len(rows) > 1024 || len(digest) != 40 {
		return nil, false
	}
	values := make([]string, len(rows))
	for index, raw := range rows {
		value, valid := raw.(string)
		if !valid || value != "0" && value != "1" || value == "1" && !plan.members[index].Original.Exists {
			return nil, false
		}
		values[index] = value
	}
	for _, action := range plan.proof.actions {
		if action.Start < 0 || action.Count < 1 || int64(action.Start)+int64(action.Count) > int64(len(values)) {
			return nil, false
		}
		owned := int32(0)
		for offset, value := range values[action.Start : action.Start+action.Count] {
			if value == "1" {
				if plan.members[int(action.Start)+offset].Original.FinishedAt != action.AppliedAt {
					return nil, false
				}
				owned++
			}
		}
		if owned != action.Cancelled {
			return nil, false
		}
	}
	encoded, err := json.Marshal(values)
	if err != nil {
		return nil, false
	}
	sum := sha1.Sum(encoded)
	if hex.EncodeToString(sum[:]) != digest {
		return nil, false
	}
	return values, true
}

// String 业务作用：默认格式化保持原成员、独立账、归属向量及控制令牌私有。
// 参数说明: 无。
// 返回：固定回收结果类别。
func (r FanoutCreatingCancelCleanupBatchResult) String() string {
	return "job.FanoutCreatingCancelCleanupBatchResult"
}

// GoString 业务作用：详细格式化不展开创建取消的清理责任与当前证据。
// 参数说明: 无。
// 返回：固定回收结果类别。
func (r FanoutCreatingCancelCleanupBatchResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录物理与缺席路由或原归属向量。
// 参数说明: 无。
// 返回：固定字符串属性，不结清未知或执行下一批。
func (r FanoutCreatingCancelCleanupBatchResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
