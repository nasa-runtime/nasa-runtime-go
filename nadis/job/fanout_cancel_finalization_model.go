package job

import "log/slog"

type FanoutCancelFinalizationProofDescription struct {
	Batch FanoutCancelBatchDescription
	Keys  []string
}

type FanoutCancelFinalizationProof struct {
	state *fanoutCancelFinalizationProofState
}

type fanoutCancelFinalizationProofState struct {
	batch *fanoutCancelBatchState
	keys  []string
}

// Description 业务作用：显式交付同次全量持久终态与索引退出观察，保留原来源而不授予普通取消批次的额外数量权限。
// 参数说明: 无。
// 返回：原完整控制、逐片记录及实际只读键的独立副本；空句柄拒绝。材料只证明历史持久记录，不代表所有旧Handler、I/O或defer已经真实退出，也不授权最终发布。
func (p *FanoutCancelFinalizationProof) Description() (FanoutCancelFinalizationProofDescription, error) {
	if p == nil || p.state == nil {
		return FanoutCancelFinalizationProofDescription{}, ErrFanoutCancelFinalizationRecord
	}
	batch := &FanoutCancelBatch{state: p.state.batch}
	v, err := batch.Description()
	if err != nil {
		return FanoutCancelFinalizationProofDescription{}, ErrFanoutCancelFinalizationRecord
	}
	return FanoutCancelFinalizationProofDescription{
		Batch: v,
		Keys:  append([]string(nil), p.state.keys...),
	}, nil
}

// String 业务作用：默认格式化保持取消根、路由、时间、令牌及逐片证据私有。
// 参数说明: 无。
// 返回：固定取消终态证据类别，不修改持久状态。
func (p FanoutCancelFinalizationProof) String() string {
	return "job.FanoutCancelFinalizationProof"
}

// GoString 业务作用：详细格式化仍不展开全量终态控制材料。
// 参数说明: 无。
// 返回：固定类别摘要。
func (p FanoutCancelFinalizationProof) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式记录取消身份、逐片路由或原控制证据。
// 参数说明: 无。
// 返回：固定字符串属性，不分配最终完成或清理权。
func (p FanoutCancelFinalizationProof) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
