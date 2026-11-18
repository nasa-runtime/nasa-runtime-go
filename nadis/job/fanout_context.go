package job

import "log/slog"

type FanoutContextDescription struct {
	FanoutID           string
	RootRunID          string
	SnapshotID         string
	ShardIndex         int32
	ShardTotal         int32
	Seq                int64
	ExecutionKey       string
	TargetNodeIdentity string
	TargetStartupID    string
	AssignmentEpoch    int64
}

type FanoutContext struct {
	state *fanoutContextState
}

type fanoutContextState struct {
	description FanoutContextDescription
}

// FanoutContext 业务作用：显式区分普通执行与原分片的稳定业务坐标，避免从派生RunID猜测Fanout身份。
// 参数说明: 无。
// 返回：Fanout执行的不可变上下文句柄；普通执行为nil、nil，空Execution拒绝。读取坐标不授予执行权。
func (e *Execution) FanoutContext() (*FanoutContext, error) {
	if e == nil || e.state == nil {
		return nil, ErrExecution
	}
	if e.state.fanout == nil {
		return nil, nil
	}
	return &FanoutContext{state: e.state.fanout}, nil
}

// Description 业务作用：交付原载荷加载原子门禁已确认的稳定分片坐标，供业务幂等及结果归属使用。
// 参数说明: 无。
// 返回：独立值副本；空句柄拒绝，不读取Redis、解释参数或延长原owner窗口。
func (f *FanoutContext) Description() (FanoutContextDescription, error) {
	if f == nil || f.state == nil {
		return FanoutContextDescription{}, ErrExecution
	}
	return f.state.description, nil
}

// String 业务作用：默认格式化保持根、快照及目标实例坐标私有。
// 参数说明: 无。
// 返回：固定分片上下文类别摘要。
func (f FanoutContext) String() string {
	return "job.FanoutContext"
}

// GoString 业务作用：详细格式化不隐式展开稳定分片身份。
// 参数说明: 无。
// 返回：固定类别，不读取持久材料。
func (f FanoutContext) GoString() string {
	return f.String()
}

// LogValue 业务作用：结构日志不自动输出可关联根与目标实例的材料。
// 参数说明: 无。
// 返回：固定字符串属性。
func (f FanoutContext) LogValue() slog.Value {
	return slog.StringValue(f.String())
}
