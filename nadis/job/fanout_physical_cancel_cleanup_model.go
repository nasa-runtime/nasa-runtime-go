package job

import (
	"errors"
	"log/slog"
)

var ErrFanoutPhysicalCancelCleanupUnknown = errors.New("nadis/job: physical cancellation cleanup outcome unknown")

type FanoutPhysicalCancelCleanupBatchResultDescription struct {
	Code              FanoutCancelCleanupCode
	RefusalCode       FanoutCancelReconciliationCode `json:"RefusalCode,omitempty"`
	PlanIntentDigest  string
	BatchIntentDigest string
	Index             int32
	Start             int32
	Count             int32
	NextCursor        int32
	ShardTotal        int32
	StartedAt         int64
	BatchCompletedAt  int64
	ExpireAt          int64
	RedisNow          int64
	Completed         bool
}

type FanoutPhysicalCancelCleanupBatchResult struct {
	description *FanoutPhysicalCancelCleanupBatchResultDescription
	confirmed   *fanoutPhysicalCleanupBatchConfirmation
}

type fanoutPhysicalCleanupBatchConfirmation struct {
	plan       *fanoutPhysicalCancelCleanupPlanState
	batch      FanoutPhysicalCancelCleanupBatchRequestDescription
	rootDigest string
	rootFields []fanoutPhysicalCleanupRootField
}

type fanoutPhysicalCleanupRootField struct {
	name   string
	length int64
}

// Description 业务作用：显式交付本批已知进度与原保留历史，不把公开游标或终态描述转换为下一批删除权。
// 参数说明: 无。
// 返回：完整标量副本或空句柄错误；真实后续推进仍须私有确认、同一计划和当前根控制复验，已知结果不清除旧Unknown。
func (r *FanoutPhysicalCancelCleanupBatchResult) Description() (FanoutPhysicalCancelCleanupBatchResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutPhysicalCancelCleanupBatchResultDescription{}, ErrFanoutCancelCleanupRead
	}
	return *r.description, nil
}

// parsePhysicalCleanupRootFields 业务作用：冻结前批真实根控制字段的长度边界，使下一批先限制字段规模再读取并复验完整已知控制摘要。
// 参数说明：
// - raw：真实桶回执内按字段名严格排序的名称与长度二元组，不包含业务字段正文。
// - plan：原全物理计划，限定当前可识别的固定根字段与原创建批次证据。
// 返回：最多1280个字段、合计不超过32MiB的私有边界；歧义、重复、错型或超限整体Unknown，不交付可跳过控制复验的前缀。
func parsePhysicalCleanupRootFields(raw any, plan *fanoutPhysicalCancelCleanupPlanState) ([]fanoutPhysicalCleanupRootField, error) {
	candidates, err := fanoutPhysicalCleanupRootCandidates(plan)
	if err != nil {
		return nil, ErrFanoutPhysicalCancelCleanupUnknown
	}
	allowed := make(map[string]bool, len(candidates))
	for _, name := range candidates {
		allowed[name] = true
	}
	rows, ok := raw.([]any)
	if !ok || len(rows) == 0 || len(rows) > 1280 {
		return nil, ErrFanoutPhysicalCancelCleanupUnknown
	}
	fields := make([]fanoutPhysicalCleanupRootField, 0, len(rows))
	previous := ""
	var used int64
	for _, raw := range rows {
		pair, ok := raw.([]any)
		if !ok || len(pair) != 2 {
			return nil, ErrFanoutPhysicalCancelCleanupUnknown
		}
		name, nameOK := pair[0].(string)
		text, textOK := pair[1].(string)
		if !nameOK || !textOK || len(text) == 0 || len(text) > 16 || len(name) == 0 || len(name) > 128 || name <= previous || !allowed[name] {
			return nil, ErrFanoutPhysicalCancelCleanupUnknown
		}
		for _, c := range []byte(name) {
			if c != ':' && c != '_' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
				return nil, ErrFanoutPhysicalCancelCleanupUnknown
			}
		}
		length, err := runRecordInteger(text)
		if err != nil || length > int64(MaxFanoutCancelFinalizationBytes)-used {
			return nil, ErrFanoutPhysicalCancelCleanupUnknown
		}
		used += length
		fields = append(fields, fanoutPhysicalCleanupRootField{
			name:   name,
			length: length,
		})
		previous = name
	}
	return fields, nil
}

// String 业务作用：默认格式化不展开原物理成员、进度、根控制摘要或清理时刻。
// 参数说明: 无。
// 返回：固定分批回收结果类别。
func (r FanoutPhysicalCancelCleanupBatchResult) String() string {
	return "job.FanoutPhysicalCancelCleanupBatchResult"
}

// GoString 业务作用：详细格式化保持清理责任链与当前控制证据私有。
// 参数说明: 无。
// 返回：固定结果类别。
func (r FanoutPhysicalCancelCleanupBatchResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录本批成员、游标、令牌或控制材料。
// 参数说明: 无。
// 返回：固定字符串属性，不结清未知或执行下一批。
func (r FanoutPhysicalCancelCleanupBatchResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
