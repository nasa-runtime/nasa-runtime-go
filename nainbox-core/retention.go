package nainbox_core

import (
	"context"
	"time"
)

const MaxRetentionBatch = 10000
const MaxRetentionRoundBudgetMS int64 = 3600000

type InboxRetentionPolicyConfig struct {
	RedeliveryHorizonMS int64
	ProcessedMinAgeMS   int64
	BatchLimit          int
	RoundTimeBudgetMS   int64
}

// InboxRetentionPolicy冻结业务声明的重投视界与最小保留窗口，不授予删除、消费或数据库控制权。
type InboxRetentionPolicy struct {
	state *inboxRetentionState
}

type inboxRetentionState struct {
	config InboxRetentionPolicyConfig
}

type InboxRetentionPolicySnapshot struct {
	Valid               bool
	RedeliveryHorizonMS int64
	ProcessedMinAgeMS   int64
	BatchLimit          int
	RoundTimeBudgetMS   int64
}

// InboxRetentionRoundReport只计原后端已确认的删除；错误必须与报告共同检查，未知提交不能假装未删除。
type InboxRetentionRoundReport struct {
	Deleted              uint64
	ClaimContended       bool
	BudgetExhausted      bool
	OldestCandidateAgeMS *int64
}

// DurableInboxRetention在已有固定来源对单一consumer执行显式清理，宿主负责监督完整轮次。
// 后端互斥身份必须包含数据库、schema及consumer；竞争失败不能继续删除。
type DurableInboxRetention interface {
	// RetentionRound 业务作用：在独立原生owner下按固定截止逐批清理已提交的过期消息标记。
	// 参数说明：
	// - ctx：覆盖取池、取锁、全部删除、观察、解锁与实际收尾的原预算。
	// - consumerName：精确消费命名空间，使用与Claim相同的身份校验。
	// - policy：整轮冻结并复验的有效策略，适配器须先复制原句柄再使用同一声明。
	// 返回：竞争报告或已确认账目及错误；只删除processed时刻严格早于整轮固定cutoff的行，未知批次不计数。
	// 轮次必须拒绝已有SQL作用域；会话锁与全部动作同一物理连接，解锁未知须实际退役连接。
	RetentionRound(ctx context.Context, consumerName string, policy *InboxRetentionPolicy) (InboxRetentionRoundReport, error)
}

// NewInboxRetentionPolicy 业务作用：在清理接流前冻结自洽的保留声明，阻止删除仍可能被来源重投的标记。
// 参数说明：
// - config：必填正重投视界，保留年龄不小于该视界，批次1至10000，轮次1至3600000毫秒。
// 返回：完整不可变候选；非法声明返回ErrInvalid，不设置默认窗口、不验证来源事实或安装执行任务。
func NewInboxRetentionPolicy(config InboxRetentionPolicyConfig) (*InboxRetentionPolicy, error) {
	if config.RedeliveryHorizonMS <= 0 || config.ProcessedMinAgeMS < config.RedeliveryHorizonMS || config.BatchLimit < 1 || config.BatchLimit > MaxRetentionBatch || config.RoundTimeBudgetMS < 1 || config.RoundTimeBudgetMS > MaxRetentionRoundBudgetMS {
		// 小于重投视界的保留窗口会把原重复重新放行为首次消费，不能靠裁剪或默认值掩盖声明冲突。
		return nil, ErrInvalid
	}
	return &InboxRetentionPolicy{state: &inboxRetentionState{config: config}}, nil
}

// Snapshot 业务作用：向适配器交付独立声明供准备和逐轮复验，不开放修改原候选的路径。
// 参数说明: 无。
// 返回：有效窗口与有限工作预算；空或零值Valid为false。
func (p *InboxRetentionPolicy) Snapshot() InboxRetentionPolicySnapshot {
	if p == nil || p.state == nil {
		return InboxRetentionPolicySnapshot{}
	}
	c := p.state.config
	return InboxRetentionPolicySnapshot{
		Valid:               true,
		RedeliveryHorizonMS: c.RedeliveryHorizonMS,
		ProcessedMinAgeMS:   c.ProcessedMinAgeMS,
		BatchLimit:          c.BatchLimit,
		RoundTimeBudgetMS:   c.RoundTimeBudgetMS,
	}
}

// RoundTimeBudget 业务作用：把已经限定的毫秒转换为无溢出的轮次时长，供适配器收紧原截止。
// 参数说明: 无。
// 返回：有效候选的1毫秒至1小时预算；无效句柄返回ErrInvalid，不创建或刷新context。
func (p *InboxRetentionPolicy) RoundTimeBudget() (time.Duration, error) {
	if p == nil || p.state == nil {
		return 0, ErrInvalid
	}
	return time.Duration(p.state.config.RoundTimeBudgetMS) * time.Millisecond, nil
}

// Equal 业务作用：比较完整业务声明，防止复用同一清理计划时静默改变重投安全窗口。
// 参数说明：
// - other：另一份冻结候选。
// 返回：两个有效候选的全部字段精确一致为true；无效候选始终不等。
func (p *InboxRetentionPolicy) Equal(other *InboxRetentionPolicy) bool {
	return p != nil && p.state != nil && other != nil && other.state != nil && p.state.config == other.state.config
}

// String 业务作用：保持候选的普通诊断为固定类型摘要，不把声明当作已经生效的清理结果。
// 参数说明: 无。
// 返回：固定策略类型摘要。
func (p InboxRetentionPolicy) String() string {
	return "nainbox_core.InboxRetentionPolicy"
}

// GoString 业务作用：详细格式化仍隐藏候选内部状态。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p InboxRetentionPolicy) GoString() string {
	return p.String()
}
