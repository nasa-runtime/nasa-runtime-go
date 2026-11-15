package job

import "log/slog"

const (
	MaxDuePlanItems    = 4096
	MaxDuePlanAdvances = 1000000
)

type DuePlanItem struct {
	Request         DueFireRequest
	MustEndInFuture bool
}

type DuePlanDescription struct {
	LogicalFireAt int64
	RedisNow      int64
	Items         []DuePlanItem
}

type DuePlan struct {
	state *duePlanState
}

type duePlanState struct {
	keyspace    *keyspaceState
	config      RuntimeConfig
	definition  *definitionState
	description DuePlanDescription
}

// Description 业务作用：交付误触发计划的独立值快照，调用方调整观察结果不能改变后续CAS所用计划。
// 参数说明: 无。
// 返回：原逻辑时刻、Redis观察时刻及有序请求链；空计划固定拒绝，切片不与内部共享。
func (p *DuePlan) Description() (DuePlanDescription, error) {
	if p == nil || p.state == nil {
		return DuePlanDescription{}, ErrDuePlanInput
	}
	description := p.state.description
	description.Items = append([]DuePlanItem(nil), description.Items...)
	return description, nil
}

// String 业务作用：默认格式化只展示计划类别，防止逻辑时刻或任务材料进入普通诊断。
// 参数说明: 无。
// 返回：固定摘要；需要查看请求链时必须显式调用Description。
func (p DuePlan) String() string {
	return "RedisJobDuePlan"
}

// GoString 业务作用：详细格式化仍保持计划材料不透明。
// 参数说明: 无。
// 返回：不含定义、配置和时刻的固定摘要。
func (p DuePlan) GoString() string {
	return "RedisJobDuePlan"
}

// LogValue 业务作用：结构化日志只保留计划类别，不自动展开内部绑定和请求。
// 参数说明: 无。
// 返回：固定字符串属性，不包含来源或调度材料。
func (p DuePlan) LogValue() slog.Value {
	return slog.StringValue("RedisJobDuePlan")
}
