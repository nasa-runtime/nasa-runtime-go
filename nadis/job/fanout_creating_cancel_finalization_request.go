package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
)

var ErrFanoutCreatingCancelFinalizationRequest = errors.New("nadis/job: creating cancellation final declaration rejected")

type FanoutCreatingCancelFinalizationRequestDescription struct {
	Proof        FanoutCreatingCancelFinalizationProofDescription
	IntentDigest string
	Keys         []string
	Arguments    [3]string
}

type FanoutCreatingCancelFinalizationRequest struct {
	state *fanoutCreatingCancelFinalizationRequestState
}

type fanoutCreatingCancelFinalizationRequestState struct {
	proof        *fanoutCreatingCancelFinalizationProofState
	intentDigest string
	keys         []string
	arguments    [3]string
}

// NewFanoutCreatingCancelFinalizationRequest 业务作用：冻结真实物理取消与独立缺席覆盖的完整最终意图，保留原批次责任且不借用全物理证明。
// 参数说明：
// - proof：同私有Keyspace及完整配置的原创建取消最终证据，公开Description、JSON或另一来源不能替代。
// 返回：完整原证据、最终坐标、三个业务参数及稳定摘要；来源、配置、必要保留期限或32MiB控制预算不成立整体拒绝。纯内存构造，不访问Redis、读取时钟、重新取得watch窗口、发布终态或清除未知责任。
func (p *RuntimeProfile) NewFanoutCreatingCancelFinalizationRequest(proof *FanoutCreatingCancelFinalizationProof) (*FanoutCreatingCancelFinalizationRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if proof == nil || proof.state == nil || proof.state.publication == nil || proof.state.publication.batch == nil || proof.state.publication.plan == nil {
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	r := proof.state
	batch := r.publication.batch
	if batch.keyspace != s.layout.keyspace || batch.config != s.description.Config {
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	v, err := (&FanoutCreatingCancelFinalizationProof{state: r}).Description()
	if err != nil {
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	retention := batch.config.FanoutRetentionMillis
	// 首次发布只能发生在观察之后，原时刻已经容不下保留期时不能靠截断或改写历史构造请求。
	if v.Publication.Batch.RedisNow <= 0 || v.Publication.Batch.RedisNow > MaxPersistentInteger || retention <= 0 || retention > MaxPersistentInteger-v.Publication.Batch.RedisNow {
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	keys := append([]string(nil), v.Publication.Batch.Keys[:7]...)
	keys = append(keys, v.Keys[5:]...)
	arguments := [3]string{
		v.Publication.Batch.Root.FanoutID,
		v.Publication.Batch.Root.CancelReason,
		strconv.FormatInt(retention, 10),
	}
	config, err := json.Marshal(batch.config)
	if err != nil {
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	observation, err := json.Marshal(v)
	if err != nil || len(observation) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutCreatingCancelFinalizationRequest
	}
	identity := []string{
		"fanout_creating_cancel_finalization_request",
		s.layout.description.Fingerprint,
		s.description.Fingerprint,
		string(config),
		string(observation),
	}
	identity = append(identity, keys...)
	identity = append(identity, arguments[:]...)
	digest := framedJobDigest(identity...)
	return &FanoutCreatingCancelFinalizationRequest{state: &fanoutCreatingCancelFinalizationRequestState{
		proof:        r,
		intentDigest: hex.EncodeToString(digest[:]),
		keys:         keys,
		arguments:    arguments,
	}}, nil
}

// Description 业务作用：显式交付原创建取消最终证据、完整动作及最终坐标，副本修改不能改动已冻结意图。
// 参数说明: 无。
// 返回：全部嵌套控制材料及坐标的独立副本；空句柄拒绝。保留期只是原业务参数，不代表已经确定完成时刻、实际到期或取得当前最终发布权。
func (r *FanoutCreatingCancelFinalizationRequest) Description() (FanoutCreatingCancelFinalizationRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCreatingCancelFinalizationRequestDescription{}, ErrFanoutCreatingCancelFinalizationRequest
	}
	v, err := (&FanoutCreatingCancelFinalizationProof{state: r.state.proof}).Description()
	if err != nil {
		return FanoutCreatingCancelFinalizationRequestDescription{}, ErrFanoutCreatingCancelFinalizationRequest
	}
	return FanoutCreatingCancelFinalizationRequestDescription{
		Proof:        v,
		IntentDigest: r.state.intentDigest,
		Keys:         append([]string(nil), r.state.keys...),
		Arguments:    r.state.arguments,
	}, nil
}

// String 业务作用：默认格式化保持原创建计划、逐批责任和最终坐标私有。
// 参数说明: 无。
// 返回：固定创建取消最终请求类别，不执行持久发布。
func (r FanoutCreatingCancelFinalizationRequest) String() string {
	return "job.FanoutCreatingCancelFinalizationRequest"
}

// GoString 业务作用：详细格式化不展开逐片证据、批次摘要和固定时刻。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutCreatingCancelFinalizationRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录身份、原因、摘要或原控制材料。
// 参数说明: 无。
// 返回：固定字符串属性，不授予最终化、普通根完成或清理权。
func (r FanoutCreatingCancelFinalizationRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
