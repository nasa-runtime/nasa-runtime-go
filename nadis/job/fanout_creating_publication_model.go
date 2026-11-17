package job

import "log/slog"

const MaxFanoutCreatingPublicationBytes = 4 * 1024 * 1024

type FanoutCreatingPublicationDescription struct {
	Batch                       FanoutCancelBatchDescription
	PlanDigest                  string
	PublishedBatches            []bool
	PublishedShardCount         int32
	UnconfirmedAbsentShardCount int32
}

type FanoutCreatingPublication struct {
	state *fanoutCreatingPublicationState
}

type fanoutCreatingPublicationState struct {
	plan      *fanoutAddShardsRequestState
	batch     *fanoutCancelBatchState
	published []bool
}

// Description 业务作用：交付取消保护内原创建计划的完整发布观察，缺席分类不取得终态或执行权。
// 参数说明: 无。
// 返回：原批次控制、计划摘要及逐批确认的独立副本；空句柄拒绝。未确认批次须当前全部缺席，观察不证明外部业务已经退出，也不许可后续不复验的取消或清理。
func (p *FanoutCreatingPublication) Description() (FanoutCreatingPublicationDescription, error) {
	if p == nil || p.state == nil {
		return FanoutCreatingPublicationDescription{}, ErrFanoutCreatingPublicationRecord
	}
	s := p.state
	b, err := (&FanoutCancelBatch{state: s.batch}).Description()
	if err != nil {
		return FanoutCreatingPublicationDescription{}, ErrFanoutCreatingPublicationRecord
	}
	return FanoutCreatingPublicationDescription{
		Batch:                       b,
		PlanDigest:                  s.plan.description.PlanDigest,
		PublishedBatches:            append([]bool(nil), s.published...),
		PublishedShardCount:         b.CreatedShardCount,
		UnconfirmedAbsentShardCount: b.Root.ShardTotal - b.CreatedShardCount,
	}, nil
}

// String 业务作用：默认格式化保持原计划、路由、创建及取消控制材料私有。
// 参数说明: 无。
// 返回：固定观察类别，不访问持久记录。
func (p FanoutCreatingPublication) String() string {
	return "job.FanoutCreatingPublication"
}

// GoString 业务作用：详细格式化不隐式展开原计划发布证据。
// 参数说明: 无。
// 返回：固定观察类别。
func (p FanoutCreatingPublication) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式记录根身份、原计划摘要、路由或取消原因。
// 参数说明: 无。
// 返回：固定字符串属性，不授予执行、终态或清理权。
func (p FanoutCreatingPublication) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
