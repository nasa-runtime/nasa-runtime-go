package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"unicode/utf8"
)

var ErrFanoutAbsentCreationCancelRequest = errors.New("nadis/job: absent fanout creation cancellation declaration rejected")

const MaxFanoutAbsentCreationCancelBytes = 4 * 1024 * 1024

type FanoutAbsentCreationCancelRequestDescription struct {
	Beginning    FanoutBeginRequestDescription
	CancelReason string
	IntentDigest string
	Keys         []string
	Arguments    [22]string
}

type FanoutAbsentCreationCancelRequest struct {
	state *fanoutAbsentCreationCancelRequestState
}

type fanoutAbsentCreationCancelRequestState struct {
	beginning   *fanoutBeginRequestState
	config      RuntimeConfig
	description FanoutAbsentCreationCancelRequestDescription
}

// NewFanoutAbsentCreationCancelRequest 业务作用：从原已移交准备权威冻结整桶缺席的取消屏障材料，不将未知Begin伪装为已确认创建。
// 参数说明：
// - beginning：同私有来源及完整配置的原Begin请求，保留真实Prepare和完整目标快照，不要求Begin已成功。
// - reason：1至4096字节且非全空白的UTF-8显式取消原因，保持原文，不从当前缺席推断业务政策。
// 返回：原根、watch、GC、三个执行索引及全部原序Shard键，连同完整原创建参数和屏障意图；构造不访问Redis、读取时钟或确认缺席，也不完成普通根或解除未知责任。
func (p *RuntimeProfile) NewFanoutAbsentCreationCancelRequest(beginning *FanoutBeginRequest, reason string) (*FanoutAbsentCreationCancelRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if beginning == nil || beginning.state == nil || len(reason) == 0 || len(reason) > 4096 ||
		!utf8.ValidString(reason) || strings.TrimSpace(reason) == "" {
		return nil, ErrFanoutAbsentCreationCancelRequest
	}
	b := beginning.state
	if b.prepared.declaration.keyspace != s.layout.keyspace || b.config != s.description.Config ||
		b.prepared.config != s.description.Config || b.prepared.declaration.config != s.description.Config ||
		b.description.ShardTotal <= 0 || b.description.ShardTotal > MaxSnapshotMembers {
		return nil, ErrFanoutAbsentCreationCancelRequest
	}
	_, prepareArgs, err := s.fanoutRootPreparePlan(b.prepared)
	if err != nil {
		return nil, ErrFanoutAbsentCreationCancelRequest
	}
	beginArgs := s.fanoutBeginArguments(b, prepareArgs[17].(string))
	k := &Keyspace{state: s.layout.keyspace}
	indexes, err := k.Fanout(b.description.Bucket)
	if err != nil {
		return nil, ErrFanoutAbsentCreationCancelRequest
	}
	keys := make([]string, 0, 6+int(b.description.ShardTotal))
	keys = append(keys, b.description.Keys[0], indexes.Roots, indexes.GC, indexes.Receipts, indexes.Ready, indexes.Leases)
	for seq := int64(0); seq < int64(b.description.ShardTotal); seq++ {
		key, keyErr := k.FanoutShard(b.description.FanoutID, seq)
		if keyErr != nil {
			return nil, ErrFanoutAbsentCreationCancelRequest
		}
		keys = append(keys, key)
	}
	view := FanoutAbsentCreationCancelRequestDescription{
		Beginning:    b.description,
		CancelReason: strings.Clone(reason),
		Keys:         keys,
	}
	for index, value := range beginArgs {
		view.Arguments[index] = value.(string)
	}
	view.Arguments[20] = view.CancelReason
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutAbsentCreationCancelRequestDescription
	}{
		Config:  b.config,
		Request: view,
	})
	if err != nil || len(material) > MaxFanoutAbsentCreationCancelBytes {
		return nil, ErrFanoutAbsentCreationCancelRequest
	}
	digest := framedJobDigest("fanout_absent_creation_cancel", s.layout.description.Fingerprint, string(material))
	view.IntentDigest = hex.EncodeToString(digest[:])
	view.Arguments[21] = view.IntentDigest
	return &FanoutAbsentCreationCancelRequest{state: &fanoutAbsentCreationCancelRequestState{
		beginning:   b,
		config:      b.config,
		description: view,
	}}, nil
}

// Description 业务作用：交付原创建意图和全部屏障坐标的独立副本，供宿主核对取消范围。
// 参数说明: 无。
// 返回：完整值及独立键集合；空句柄拒绝。副本、JSON或原请求存在不证明当前缺席，也不授予普通根收尾或清理权。
func (r *FanoutAbsentCreationCancelRequest) Description() (FanoutAbsentCreationCancelRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutAbsentCreationCancelRequestDescription{}, ErrFanoutAbsentCreationCancelRequest
	}
	view := r.state.description
	view.Keys = append([]string(nil), view.Keys...)
	return view, nil
}

// String 业务作用：默认格式化不公开原快照、根坐标或取消原因。
// 参数说明: 无。
// 返回：固定请求类别，不形成缺席证明。
func (r FanoutAbsentCreationCancelRequest) String() string {
	return "job.FanoutAbsentCreationCancelRequest"
}

// GoString 业务作用：详细格式化保持原跨槽控制材料私有。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutAbsentCreationCancelRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开原创建身份、快照、摘要或取消原因。
// 参数说明: 无。
// 返回：固定字符串属性，不确认当前持久状态。
func (r FanoutAbsentCreationCancelRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
