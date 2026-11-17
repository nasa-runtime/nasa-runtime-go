package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
)

var ErrFanoutAbsentCreationCancelFinalizationRequest = errors.New("nadis/job: absent creation cancellation final declaration rejected")

type FanoutAbsentCreationCancelFinalizationRequestDescription struct {
	Original     FanoutAbsentCreationCancelRequestDescription
	Confirmation FanoutAbsentCreationCancelResultDescription
	Keys         []string
	Arguments    [3]string
	IntentDigest string
}

type FanoutAbsentCreationCancelFinalizationRequest struct {
	state *fanoutAbsentCreationCancelFinalizationRequestState
}

type fanoutAbsentCreationCancelFinalizationRequestState struct {
	barrier     *fanoutAbsentCreationCancelRequestState
	config      RuntimeConfig
	description FanoutAbsentCreationCancelFinalizationRequestDescription
}

// NewFanoutAbsentCreationCancelFinalizationRequest 业务作用：从真实整桶缺席屏障冻结独立最终取消材料，保留原创建权威和完整保护历史。
// 参数说明：
// - protected：同私有来源及完整配置的真实屏障OK或ADOPTED结果，不接受公开描述或裸CANCELLING。
// 返回：原root/watch/completion/GC/receipts/ready/leases及全部原序Shard的7+N最终坐标、原三参数和完整意图；构造不访问Redis或读取时钟，不确认当前缺席、重设期限、发布终态或完成普通根。
func (p *RuntimeProfile) NewFanoutAbsentCreationCancelFinalizationRequest(protected *FanoutAbsentCreationCancelResult) (*FanoutAbsentCreationCancelFinalizationRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if protected == nil || protected.description == nil || protected.confirmed == nil {
		return nil, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	r, ack := protected.confirmed, *protected.description
	b := r.beginning
	if b.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config ||
		b.config != s.description.Config || b.prepared.config != s.description.Config ||
		b.prepared.declaration.config != s.description.Config ||
		(ack.Code != FanoutCancelOK && ack.Code != FanoutCancelAdopted) || ack.RootRefusalCode != 0 ||
		ack.State != FanoutRootCancelling || ack.ShardTotal != b.description.ShardTotal ||
		ack.ObservedAbsent != b.description.ShardTotal || ack.ProtectedAt <= 0 ||
		ack.NextWatchAt != ack.ProtectedAt || ack.RedisNow < ack.ProtectedAt || ack.RedisNow > MaxPersistentInteger {
		return nil, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	// 已知观察已经无法容纳原保留期时不形成可发布材料；未来动作仍须以实际服务端时刻重新核对，不借构造重新计时。
	if r.config.FanoutRetentionMillis > MaxPersistentInteger-ack.RedisNow {
		return nil, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	k := &Keyspace{state: s.layout.keyspace}
	indexes, err := k.Fanout(b.description.Bucket)
	if err != nil {
		return nil, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	keys := make([]string, 0, 7+int(b.description.ShardTotal))
	keys = append(keys, r.description.Keys[0], indexes.Roots, indexes.Completion, indexes.GC, indexes.Receipts, indexes.Ready, indexes.Leases)
	keys = append(keys, r.description.Keys[6:]...)
	view := FanoutAbsentCreationCancelFinalizationRequestDescription{
		Original:     r.description,
		Confirmation: ack,
		Keys:         keys,
		Arguments: [3]string{
			b.description.FanoutID,
			r.description.CancelReason,
			strconv.FormatInt(r.config.FanoutRetentionMillis, 10),
		},
	}
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutAbsentCreationCancelFinalizationRequestDescription
	}{
		Config:  r.config,
		Request: view,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	digest := framedJobDigest("fanout_absent_creation_cancel_finalization_request", s.layout.description.Fingerprint, string(material))
	view.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutAbsentCreationCancelFinalizationRequest{state: &fanoutAbsentCreationCancelFinalizationRequestState{
		barrier:     r,
		config:      r.config,
		description: view,
	}}, nil
}

// Description 业务作用：交付原完整屏障、真实确认及最终坐标的独立副本，不从公开值重建最终发布权威。
// 参数说明: 无。
// 返回：全部标量、数组及两层键集合的独立副本；空句柄拒绝。修改不影响原冻结材料，不延长保留期或确认当前完成。
func (r *FanoutAbsentCreationCancelFinalizationRequest) Description() (FanoutAbsentCreationCancelFinalizationRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutAbsentCreationCancelFinalizationRequestDescription{}, ErrFanoutAbsentCreationCancelFinalizationRequest
	}
	view := r.state.description
	view.Keys = append([]string(nil), view.Keys...)
	view.Original.Keys = append([]string(nil), view.Original.Keys...)
	return view, nil
}

// String 业务作用：默认格式化保持最终请求的原快照、身份和屏障历史私有。
// 参数说明: 无。
// 返回：固定最终请求类别，不取得发布或清理权威。
func (r FanoutAbsentCreationCancelFinalizationRequest) String() string {
	return "job.FanoutAbsentCreationCancelFinalizationRequest"
}

// GoString 业务作用：详细格式化不展开独立屏障的控制材料。
// 参数说明: 无。
// 返回：固定最终请求类别。
func (r FanoutAbsentCreationCancelFinalizationRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式输出原创建快照、原因、摘要或时刻。
// 参数说明: 无。
// 返回：固定字符串属性，不确认当前持久后置。
func (r FanoutAbsentCreationCancelFinalizationRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
