package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"
)

const MaxFanoutFinishControlBytes = 32 * 1024

var ErrFanoutFinishRequest = errors.New("nadis/job: fanout finish request rejected")

type FanoutFinishRequestDescription struct {
	Qualifier          string
	Namespace          string
	Bucket             uint32
	ProtocolVersion    int32
	FanoutID           string
	RootRunID          string
	SnapshotID         string
	Seq                int64
	ShardTotal         int32
	ShardRunID         string
	ExecutionKey       string
	TargetNodeIdentity string
	TargetStartupID    string
	AssignmentEpoch    int64
	AssignmentCount    int32
	WorkerName         string
	ContractRevision   int64
	SchemaID           string
	WireCodec          WireCodec
	Attempt            int32
	AttemptToken       int64
	Owner              string
	ResultCode         ResultCode
	ResultSummary      string
	MaxAttempts        int32
	RetryDelayMillis   int64
	Keys               [8]string
	Arguments          [14]string
	IntentDigest       string
}

type FanoutFinishRequest struct {
	state *fanoutFinishRequestState
}

type fanoutFinishRequestState struct {
	origin      *fanoutRenewRequestState
	description FanoutFinishRequestDescription
}

// NewFinishRequest 业务作用：沿原本地Worker与真实RUNNING观察冻结分片完成意图，结果不能被改绑到另一执行责任。
// 参数说明：
// - observed：同私有Keyspace的完整RUNNING记录，原owner、目标、合同和正token须匹配本catalog。
// - outcome：原NewOutcome形成的完整业务结果，摘要按冻结配置在UTF-8字符边界截断。
// 返回：原八键十四参数及有界不可变控制；空结果或外来记录拒绝。历史过期记录仅提供定位，不读时钟、占Source、访问Redis、确认业务退出或推进根计数。
func (c *FanoutHandlerCatalog) NewFinishRequest(observed *FanoutShardRecord, outcome *Outcome) (*FanoutFinishRequest, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	if outcome == nil || outcome.description == nil {
		return nil, ErrOutcome
	}
	origin, err := c.NewRenewRequest(observed)
	if err != nil {
		return nil, ErrFanoutFinishRequest
	}
	return freezeFanoutFinishRequest(origin.state, outcome.description)
}

// freezeFanoutFinishRequest 业务作用：让原记录与后续本地owner共用相同完成坐标、摘要预算和配置绑定，不构造虚假的持久观察。
// 参数说明：
// - origin：原私有观察或领取链已验证的执行控制，不含业务参数或快照正文。
// - outcome：已冻结的业务结果；仍复验共同结果码和独立输入预算。
// 返回：单独32KiB控制及最多16MiB摘要的完成材料；坐标、编码或预算异常拒绝，不产生持久或本地执行权。
func freezeFanoutFinishRequest(origin *fanoutRenewRequestState, outcome *OutcomeDescription) (*FanoutFinishRequest, error) {
	if origin == nil || origin.declaration == nil || outcome == nil {
		return nil, ErrFanoutFinishRequest
	}
	code, err := outcome.Code.WireName()
	if err != nil || len(outcome.Summary) > MaxRunFinishInputBytes || !utf8.ValidString(outcome.Summary) {
		return nil, ErrOutcome
	}
	d := origin.description
	declaration := origin.declaration
	definition := declaration.definition.description
	k := &Keyspace{
		state: declaration.keyspace,
	}
	indices, err := k.Fanout(d.Bucket)
	if err != nil {
		return nil, ErrFanoutFinishRequest
	}
	root, err := k.FanoutRoot(d.FanoutID)
	if err != nil {
		return nil, ErrFanoutFinishRequest
	}
	shardRunID, err := ShardRunID(d.FanoutID, d.Seq)
	if err != nil {
		return nil, ErrFanoutFinishRequest
	}
	executionKey, err := k.ExecutionKey(d.FanoutID, d.Seq)
	// 完成聚合必须沿原Keyspace重新派生幂等身份，历史文本不能替换真正执行的分片。
	if err != nil || executionKey != d.ExecutionKey {
		return nil, ErrFanoutFinishRequest
	}
	summary := outcome.Summary
	limit := int(origin.config.MaxResultSummaryBytes)
	if len(summary) > limit {
		// 摘要保留完整UTF-8字符；小保留预算不应把原大输入继续留在请求内存中。
		for limit > 0 && !utf8.RuneStart(summary[limit]) {
			limit--
		}
		summary = summary[:limit]
	}
	summary = strings.Clone(summary)
	view := FanoutFinishRequestDescription{
		Qualifier:          d.Qualifier,
		Namespace:          d.Namespace,
		Bucket:             d.Bucket,
		ProtocolVersion:    d.ProtocolVersion,
		FanoutID:           d.FanoutID,
		RootRunID:          d.RootRunID,
		SnapshotID:         d.SnapshotID,
		Seq:                d.Seq,
		ShardTotal:         d.ShardTotal,
		ShardRunID:         shardRunID,
		ExecutionKey:       executionKey,
		TargetNodeIdentity: d.TargetNodeIdentity,
		TargetStartupID:    d.TargetStartupID,
		AssignmentEpoch:    d.AssignmentEpoch,
		AssignmentCount:    d.AssignmentCount,
		WorkerName:         d.WorkerName,
		ContractRevision:   d.ContractRevision,
		SchemaID:           d.SchemaID,
		WireCodec:          d.WireCodec,
		Attempt:            d.Attempt,
		AttemptToken:       d.AttemptToken,
		Owner:              d.Owner,
		ResultCode:         outcome.Code,
		ResultSummary:      summary,
		MaxAttempts:        definition.MaxAttempts,
		RetryDelayMillis:   definition.RetryDelayMillis,
		Keys: [8]string{
			d.Keys[0],
			indices.Leases,
			indices.Ready,
			indices.Receipts,
			root,
			indices.Roots,
			indices.Completion,
			indices.GC,
		},
		Arguments: [14]string{
			shardRunID,
			d.Owner,
			strconv.FormatInt(d.AttemptToken, 10),
			d.WorkerName,
			code,
			summary,
			strconv.FormatInt(int64(definition.MaxAttempts), 10),
			strconv.FormatInt(definition.RetryDelayMillis, 10),
			strconv.FormatInt(origin.config.FanoutRetentionMillis, 10),
			"FANOUT",
			d.FanoutID,
			strconv.FormatInt(d.Seq, 10),
			strconv.FormatInt(d.AssignmentEpoch, 10),
			executionKey,
		},
	}
	control := view
	control.ResultSummary, control.Arguments[5] = "", ""
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutFinishRequestDescription
	}{
		Config:  origin.config,
		Request: control,
	})
	// 控制和摘要分别限额，大摘要不参与重复JSON转义；意图摘要仍逐字节绑定最终保留的业务结果。
	if err != nil || len(material) > MaxFanoutFinishControlBytes-64 {
		return nil, ErrFanoutFinishRequest
	}
	digest := framedJobDigest("fanout_finish_request", string(material), summary)
	view.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutFinishRequest{
		state: &fanoutFinishRequestState{
			origin:      origin,
			description: view,
		},
	}, nil
}

// ResolveFinishRequest 业务作用：找回完成意图的精确原Worker函数，公开同形或另一声明不能替换本地业务绑定。
// 参数说明：
// - request：本私有来源、完整配置及原精确声明冻结的完成材料。
// 返回：独立声明wrapper与原函数；空句柄、外来来源、配置或声明不同拒绝。不访问当前持久状态或确认Handler真实退出。
func (c *FanoutHandlerCatalog) ResolveFinishRequest(request *FanoutFinishRequest) (HandlerBinding, error) {
	if c == nil || c.state == nil {
		return HandlerBinding{}, ErrFanoutHandlerCatalog
	}
	if request == nil || request.state == nil {
		return HandlerBinding{}, ErrFanoutFinishRequest
	}
	binding, err := c.ResolveRenewRequest(&FanoutRenewRequest{
		state: request.state.origin,
	})
	if err != nil {
		return HandlerBinding{}, ErrFanoutFinishRequest
	}
	return binding, nil
}

// Description 业务作用：显式交付分片完成的身份、截断结果及共同原协议，不把请求构造当作已完成事实。
// 参数说明: 无。
// 返回：八键十四参数及原控制的独立值副本；数组可独立修改，空请求拒绝，不释放执行权或增加根终态计数。
func (r *FanoutFinishRequest) Description() (FanoutFinishRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutFinishRequestDescription{}, ErrFanoutFinishRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持完成坐标、token和业务摘要私有。
// 参数说明: 无。
// 返回：固定完成请求类别，不访问持久状态。
func (r FanoutFinishRequest) String() string {
	return "job.FanoutFinishRequest"
}

// GoString 业务作用：详细格式化不隐式披露完成意图或摘要正文。
// 参数说明: 无。
// 返回：固定请求类别摘要。
func (r FanoutFinishRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志要求显式读取结果，避免默认输出原执行身份和敏感摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不提交结果或开放重试。
func (r FanoutFinishRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
