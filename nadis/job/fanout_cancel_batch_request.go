package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
)

var ErrFanoutCancelBatchRequest = errors.New("nadis/job: fanout cancellation batch declaration rejected")

type FanoutCancelBatchRequestDescription struct {
	Batch        FanoutCancelBatchDescription
	IntentDigest string
}

type FanoutCancelBatchRequest struct {
	state *fanoutCancelBatchRequestState
}

type fanoutCancelBatchRequestState struct {
	batch        *fanoutCancelBatchState
	intentDigest string
}

// NewFanoutCancelBatchRequest 业务作用：保留原有界取消观察的全部控制材料及完整配置，固定后续显式请求的意图而不重新选择游标或目标。
// 参数说明：
// - batch：本profile同私有Keyspace及完整运行参数的原只读观察，不能以公开描述、JSON或外来来源替代。
// 返回：纯内存请求及完整观察摘要；空材料、来源或配置不一致整体拒绝。不访问Redis、不更新观察时刻、不推进取消，也不证明当前事实或后续重放仍获授权。
func (p *RuntimeProfile) NewFanoutCancelBatchRequest(batch *FanoutCancelBatch) (*FanoutCancelBatchRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if batch == nil || batch.state == nil {
		return nil, ErrFanoutCancelBatchRequest
	}
	b := batch.state
	// 相似公开坐标不能替代原来源，完整配置还包含共享fingerprint之外的本地控制预算。
	if b.keyspace != s.layout.keyspace || b.config != s.description.Config {
		return nil, ErrFanoutCancelBatchRequest
	}
	config, err := json.Marshal(b.config)
	if err != nil {
		return nil, ErrFanoutCancelBatchRequest
	}
	observation, err := json.Marshal(b.description)
	if err != nil {
		return nil, ErrFanoutCancelBatchRequest
	}
	// 摘要绑定尾部分片和原全部控制事实；它是请求身份，不能代替执行时当前权威复验或持久完成证据。
	digest := framedJobDigest("fanout_cancel_batch_request", s.layout.description.Fingerprint, string(config), string(observation))
	return &FanoutCancelBatchRequest{state: &fanoutCancelBatchRequestState{
		batch:        b,
		intentDigest: hex.EncodeToString(digest[:]),
	}}, nil
}

// Description 业务作用：显式交付原完整取消观察和固定意图，调用方修改副本不能改变既有请求或历史路由。
// 参数说明: 无。
// 返回：根、计数、时间、路由及原键参数的独立副本与摘要；空句柄拒绝。缺席不证明未发布，声明计数不证明物理排干，摘要不授予执行或自动重试权。
func (r *FanoutCancelBatchRequest) Description() (FanoutCancelBatchRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCancelBatchRequestDescription{}, ErrFanoutCancelBatchRequest
	}
	batch := &FanoutCancelBatch{state: r.state.batch}
	v, err := batch.Description()
	if err != nil {
		return FanoutCancelBatchRequestDescription{}, ErrFanoutCancelBatchRequest
	}
	return FanoutCancelBatchRequestDescription{
		Batch:        v,
		IntentDigest: r.state.intentDigest,
	}, nil
}

// String 业务作用：默认格式化保持取消原因、身份、路由和控制令牌私有。
// 参数说明: 无。
// 返回：固定取消请求类别，不读取或修改持久记录。
func (r FanoutCancelBatchRequest) String() string {
	return "job.FanoutCancelBatchRequest"
}

// GoString 业务作用：详细格式化仍不展开原观察或取消意图摘要。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCancelBatchRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录取消范围、业务原因、目标或租约材料。
// 参数说明: 无。
// 返回：固定字符串属性，不形成执行或清理许可。
func (r FanoutCancelBatchRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
