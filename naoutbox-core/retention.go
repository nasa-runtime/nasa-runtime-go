package naoutbox_core

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"
)

const MaxRetentionBatch = 10000
const MaxRetentionRoundBudgetMS int64 = 3600000
const MaxDeadApprovalBytes = 128

type RetentionPolicyConfig struct {
	DispatchedMinAgeMS int64
	BatchLimit         int
	RoundTimeBudgetMS  int64
	ArchiveRequired    bool
	DeleteDead         bool
	DeadMinAgeMS       *int64
	DeadApproval       *string
}

// OutboxRetentionPolicy只保存有界、不可变的保留声明，不取得归档、审批或数据库删除资格。
type OutboxRetentionPolicy struct {
	state *retentionPolicyState
}

type retentionPolicyState struct {
	dispatchedMinAgeMS int64
	batchLimit         int
	roundTimeBudgetMS  int64
	archiveRequired    bool
	deleteDead         bool
	deadMinAgeMS       int64
	hasDeadMinAge      bool
	deadApproval       string
	hasDeadApproval    bool
}

type RetentionPolicySnapshot struct {
	Valid                 bool
	DispatchedMinAgeMS    int64
	BatchLimit            int
	RoundTimeBudgetMS     int64
	ArchiveRequired       bool
	DeleteDead            bool
	DeadMinAgeMS          int64
	RetainedApprovalBytes int
}

// RetentionRoundReport只累计本轮已确认事实；失败时已提交批次仍保留，未知提交不计入删除数。
type RetentionRoundReport struct {
	Archived             uint64
	DeletedDispatched    uint64
	DeletedDead          uint64
	ClaimContended       bool
	BudgetExhausted      bool
	OldestCandidateAgeMS *int64
}

// DurableOutboxRetention由已冻结来源、策略与归档配置的持久适配器实现，宿主监督完整单轮责任。
type DurableOutboxRetention interface {
	// RetentionRound 业务作用：在独立清理权威下推进一轮有界终态归档及删除，不接纳普通业务事务。
	// 参数说明：
	// - ctx：整轮原预算，不按事件或批次续期。
	// - nowMS：统一非负Unix毫秒，所有保留窗口采用同一基准。
	// 返回：只累计确认事实，错误保留此前已提交批次，未知提交不代表源行仍在；实际执行和收尾不得逃逸。
	RetentionRound(ctx context.Context, nowMS int64) (RetentionRoundReport, error)
}

// NewOutboxRetentionPolicy 业务作用：在任何归档或删除副作用前冻结明确的保留窗口、候选上限、轮次预算与死信处置声明。
// 参数说明：
// - ctx：校验、复制与最终观察共用的原准备预算。
// - config：已投递最小年龄为正、批次1至10000、轮次1至3600000毫秒；死信处置另需正年龄和完整批准标识，调用结束前不得并发修改可选值。
// 返回：完整不可变候选；非法或交付前取消拒绝，不安装全局策略、验证外部审批、创建后台任务或开放删除。
func NewOutboxRetentionPolicy(ctx context.Context, config RetentionPolicyConfig) (*OutboxRetentionPolicy, error) {
	if ctx == nil {
		observeRetentionPolicy(false, false)
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		observeRetentionPolicy(false, true)
		return nil, err
	}
	if !validRetentionConfig(config) {
		observeRetentionPolicy(false, false)
		return nil, ErrInvalid
	}
	state := &retentionPolicyState{
		dispatchedMinAgeMS: config.DispatchedMinAgeMS,
		batchLimit:         config.BatchLimit,
		roundTimeBudgetMS:  config.RoundTimeBudgetMS,
		archiveRequired:    config.ArchiveRequired,
		deleteDead:         config.DeleteDead,
		hasDeadMinAge:      config.DeadMinAgeMS != nil,
		hasDeadApproval:    config.DeadApproval != nil,
	}
	if config.DeadMinAgeMS != nil {
		state.deadMinAgeMS = *config.DeadMinAgeMS
	}
	if config.DeadApproval != nil {
		state.deadApproval = strings.Clone(*config.DeadApproval)
	}
	observeRetentionPolicy(true, false)
	outboxLogger.Info("outbox retention policy frozen", "operation", "retention_policy_create", "batch_limit", state.batchLimit, "round_time_budget_ms", state.roundTimeBudgetMS, "archive_required", state.archiveRequired, "delete_dead", state.deleteDead)
	// 候选尚未赋予任何执行权限，最终观察同样使用原预算，不能交付已经过期的准备结果。
	if err := ctx.Err(); err != nil {
		observeRetentionPolicy(false, true)
		return nil, err
	}
	return &OutboxRetentionPolicy{state: state}, nil
}

// validRetentionConfig 业务作用：拒绝无窗口或无预算的清理声明，并限制所有保留的批准材料，避免停用字段绕过内存边界。
// 参数说明：
// - config：调用结束前不得并发修改的完整声明及可选值。
// 返回：窗口、预算及活动死信处置字段自洽时true；不修正数值或裁剪标识。
func validRetentionConfig(config RetentionPolicyConfig) bool {
	if config.DispatchedMinAgeMS <= 0 || config.BatchLimit < 1 || config.BatchLimit > MaxRetentionBatch || config.RoundTimeBudgetMS < 1 || config.RoundTimeBudgetMS > MaxRetentionRoundBudgetMS {
		return false
	}
	if config.DeadApproval != nil && (len(*config.DeadApproval) > MaxDeadApprovalBytes || !utf8.ValidString(*config.DeadApproval)) {
		return false
	}
	if !config.DeleteDead {
		return true
	}
	// 死信离流不等于允许删除；活动声明必须同时具备最小年龄和独立、精确且有限的批准标识。
	return config.DeadMinAgeMS != nil && *config.DeadMinAgeMS > 0 && config.DeadApproval != nil && validTenant(*config.DeadApproval) && strings.TrimSpace(*config.DeadApproval) == *config.DeadApproval
}

// Snapshot 业务作用：观察冻结的执行边界，不输出批准材料或把候选有效性当作数据库清理授权。
// 参数说明: 无。
// 返回：独立快照；无效句柄Valid为false，死信未启用时DeadMinAgeMS为0。
func (p *OutboxRetentionPolicy) Snapshot() RetentionPolicySnapshot {
	if p == nil || p.state == nil {
		return RetentionPolicySnapshot{}
	}
	s := p.state
	snapshot := RetentionPolicySnapshot{
		Valid:                 true,
		DispatchedMinAgeMS:    s.dispatchedMinAgeMS,
		BatchLimit:            s.batchLimit,
		RoundTimeBudgetMS:     s.roundTimeBudgetMS,
		ArchiveRequired:       s.archiveRequired,
		DeleteDead:            s.deleteDead,
		RetainedApprovalBytes: len(s.deadApproval),
	}
	if s.deleteDead {
		snapshot.DeadMinAgeMS = s.deadMinAgeMS
	}
	return snapshot
}

// DeadApproval 业务作用：只向显式死信处置流程交付原冻结批准标识，不把停用字段或默认值解释成批准。
// 参数说明: 无。
// 返回：有效且启用死信处置时交付精确标识与true，停用为false；零或nil句柄拒绝，不验证外部审批流程。
func (p *OutboxRetentionPolicy) DeadApproval() (string, bool, error) {
	if p == nil || p.state == nil {
		return "", false, ErrInvalid
	}
	if !p.state.deleteDead {
		return "", false, nil
	}
	return p.state.deadApproval, true, nil
}

// RoundTimeBudget 业务作用：将已验证的单轮毫秒上限转换为不会溢出的时长，供执行器约束原剩余预算。
// 参数说明: 无。
// 返回：有效候选交付1毫秒至1小时；无效句柄拒绝，不创建或更新context期限。
func (p *OutboxRetentionPolicy) RoundTimeBudget() (time.Duration, error) {
	if p == nil || p.state == nil {
		return 0, ErrInvalid
	}
	return time.Duration(p.state.roundTimeBudgetMS) * time.Millisecond, nil
}

// Equal 业务作用：比较完整保留声明，供执行角色接受同内容配置而拒绝静默替换保留窗口或批准材料。
// 参数说明：
// - other：另一份冻结候选。
// 返回：两个有效声明的全部值与可选字段存在性一致时true，包括未启用的字段；无效对象始终不等。
func (p *OutboxRetentionPolicy) Equal(other *OutboxRetentionPolicy) bool {
	return p != nil && p.state != nil && other != nil && other.state != nil && *p.state == *other.state
}

// String 业务作用：普通诊断保持批准标识私有。
// 参数说明: 无。
// 返回：固定候选类型摘要。
func (p OutboxRetentionPolicy) String() string {
	return "naoutbox_core.OutboxRetentionPolicy"
}

// GoString 业务作用：详细格式化同样不展开批准材料或私有声明。
// 参数说明: 无。
// 返回：固定安全摘要。
func (p OutboxRetentionPolicy) GoString() string {
	return p.String()
}
