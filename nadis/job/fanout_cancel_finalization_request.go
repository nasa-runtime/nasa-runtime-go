package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
)

var ErrFanoutCancelFinalizationRequest = errors.New("nadis/job: fanout cancellation final declaration rejected")

type FanoutCancelFinalizationRequestDescription struct {
	Proof        FanoutCancelFinalizationProofDescription
	IntentDigest string
	Keys         []string
	Arguments    [3]string
}

type FanoutCancelFinalizationRequest struct {
	state *fanoutCancelFinalizationRequestState
}

type fanoutCancelFinalizationRequestState struct {
	proof        *fanoutCancelFinalizationProofState
	intentDigest string
	keys         []string
	arguments    [3]string
}

// NewFanoutCancelFinalizationRequest 业务作用：固定原全量终态证据、完整配置和最终发布坐标，不把公开计数或新时间替代原取消意图。
// 参数说明：
// - proof：本profile同私有Keyspace及完整参数的原全量持久终态证据，不能以公开Description、JSON或其它来源替代。
// 返回：纯内存固定请求及摘要；空材料、来源或配置不同、共同精确整数下不可能容纳保留期整体拒绝。不读写Redis、不重新计时、不发布最终状态，也不证明当前门禁仍然成立。
func (p *RuntimeProfile) NewFanoutCancelFinalizationRequest(proof *FanoutCancelFinalizationProof) (*FanoutCancelFinalizationRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if proof == nil || proof.state == nil || proof.state.batch == nil {
		return nil, ErrFanoutCancelFinalizationRequest
	}
	r := proof.state
	if r.batch.keyspace != s.layout.keyspace || r.batch.config != s.description.Config {
		return nil, ErrFanoutCancelFinalizationRequest
	}
	v, err := (&FanoutCancelFinalizationProof{state: r}).Description()
	if err != nil {
		return nil, ErrFanoutCancelFinalizationRequest
	}
	retention := r.batch.config.FanoutRetentionMillis
	// 实际首次发布不早于原观察，原时刻已容不下保留期时不能靠截断或改旧时间构造可发送请求。
	if v.Batch.RedisNow <= 0 || v.Batch.RedisNow > MaxPersistentInteger || retention <= 0 || retention > MaxPersistentInteger-v.Batch.RedisNow {
		return nil, ErrFanoutCancelFinalizationRequest
	}
	keys := append([]string(nil), v.Batch.Keys[:7]...)
	keys = append(keys, v.Keys[5:]...)
	arguments := [3]string{
		v.Batch.Root.FanoutID,
		v.Batch.Root.CancelReason,
		strconv.FormatInt(retention, 10),
	}
	config, err := json.Marshal(r.batch.config)
	if err != nil {
		return nil, ErrFanoutCancelFinalizationRequest
	}
	observation, err := json.Marshal(v)
	if err != nil {
		return nil, ErrFanoutCancelFinalizationRequest
	}
	identity := []string{"fanout_cancel_finalization_request", s.layout.description.Fingerprint, string(config), string(observation)}
	identity = append(identity, keys...)
	identity = append(identity, arguments[:]...)
	digest := framedJobDigest(identity...)
	return &FanoutCancelFinalizationRequest{state: &fanoutCancelFinalizationRequestState{
		proof:        r,
		intentDigest: hex.EncodeToString(digest[:]),
		keys:         keys,
		arguments:    arguments,
	}}, nil
}

// Description 业务作用：显式交付原全量证据、最终坐标及固定意图，副本修改不能改变既有请求或历史事实。
// 参数说明: 无。
// 返回：完整深拷贝及原参数；空句柄拒绝。保留期参数不表示根已经终态或已经确定实际到期，执行仍须当前完整复验，不能以此释放真实业务责任或清未知。
func (r *FanoutCancelFinalizationRequest) Description() (FanoutCancelFinalizationRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCancelFinalizationRequestDescription{}, ErrFanoutCancelFinalizationRequest
	}
	v, err := (&FanoutCancelFinalizationProof{state: r.state.proof}).Description()
	if err != nil {
		return FanoutCancelFinalizationRequestDescription{}, ErrFanoutCancelFinalizationRequest
	}
	return FanoutCancelFinalizationRequestDescription{
		Proof:        v,
		IntentDigest: r.state.intentDigest,
		Keys:         append([]string(nil), r.state.keys...),
		Arguments:    r.state.arguments,
	}, nil
}

// String 业务作用：默认格式化保持最终取消的根身份、证据、原原因及控制材料私有。
// 参数说明: 无。
// 返回：固定最终取消请求类别，不执行持久发布。
func (r FanoutCancelFinalizationRequest) String() string {
	return "job.FanoutCancelFinalizationRequest"
}

// GoString 业务作用：详细格式化仍不展开全量记录或最终请求摘要。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCancelFinalizationRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录最终请求坐标、时间、业务原因或逐片证据。
// 参数说明: 无。
// 返回：固定字符串属性，不授予最终完成或回收权。
func (r FanoutCancelFinalizationRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
