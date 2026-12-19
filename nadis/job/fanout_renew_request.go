package job

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
)

const MaxFanoutRenewRequestBytes = 32 * 1024

var ErrFanoutRenewRequest = errors.New("nadis/job: fanout renewal request rejected")

type FanoutRenewRequestDescription struct {
	Qualifier          string
	Namespace          string
	Bucket             uint32
	ProtocolVersion    int32
	FanoutID           string
	RootRunID          string
	SnapshotID         string
	Seq                int64
	ShardTotal         int32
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
	Keys               [3]string
	Arguments          [4]string
	IntentDigest       string
}

type FanoutRenewRequest struct {
	state *fanoutRenewRequestState
}

type fanoutRenewRequestState struct {
	native      *nativeInitialDeliveryObservation
	declaration *executorDeclarationState
	config      RuntimeConfig
	description FanoutRenewRequestDescription
}

// NewRenewRequest 业务作用：沿本catalog原Worker绑定与真实运行中分片观察冻结单次续租坐标，不能从公开字符串指定另一执行权。
// 参数说明：
// - observed：同私有Keyspace读取的完整RUNNING观察；历史租约仅为请求定位，不证明当前仍持权。
// 返回：最多32KiB且不含业务正文的三键四参数请求；来源、目标、角色、合同或正token不成立拒绝。纯构造不读时钟或Redis，不确认marker、借用Source、延长本地窗口或调用Handler。
func (c *FanoutHandlerCatalog) NewRenewRequest(observed *FanoutShardRecord) (*FanoutRenewRequest, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	s := c.state
	if observed == nil || observed.description == nil || observed.keyspace != s.profile.layout.keyspace {
		return nil, ErrFanoutRenewRequest
	}
	v := *observed.description
	binding, err := c.Resolve(v.WorkerName)
	if err != nil {
		return nil, ErrFanoutRenewRequest
	}
	d := binding.Declaration.state
	i := d.identity.description
	definition := d.definition.description
	token, err := runRecordInteger(v.AttemptToken)
	// 同名合同和历史owner不能替换原本地目标，续租材料必须保持同一Node、Startup及正attempt/token。
	if err != nil || token <= 0 || v.AttemptToken != strconv.FormatInt(token, 10) || v.State != StateRunning || v.Attempt <= 0 || v.LeaseUntil <= 0 ||
		v.Owner != i.ExecutorID || v.TargetNodeIdentity != i.NodeIdentity || v.TargetStartupID != i.StartupID ||
		!d.description.FanoutCapable || definition.Trigger != TriggerFanoutOnly || d.config != s.profile.description.Config ||
		v.ContractRevision != definition.ContractRevision || v.SchemaID != definition.SchemaID {
		return nil, ErrFanoutRenewRequest
	}
	allowed := false
	for _, codec := range definition.Codecs {
		if codec == v.WireCodec {
			allowed = true
			break
		}
	}
	if !allowed {
		return nil, ErrFanoutRenewRequest
	}
	description := FanoutRenewRequestDescription{
		Qualifier:          v.Qualifier,
		Namespace:          v.Namespace,
		Bucket:             v.Bucket,
		ProtocolVersion:    v.ProtocolVersion,
		FanoutID:           v.FanoutID,
		RootRunID:          v.RootRunID,
		SnapshotID:         v.SnapshotID,
		Seq:                v.Seq,
		ShardTotal:         v.ShardTotal,
		ExecutionKey:       v.ExecutionKey,
		TargetNodeIdentity: v.TargetNodeIdentity,
		TargetStartupID:    v.TargetStartupID,
		AssignmentEpoch:    v.AssignmentEpoch,
		AssignmentCount:    v.AssignmentCount,
		WorkerName:         v.WorkerName,
		ContractRevision:   v.ContractRevision,
		SchemaID:           v.SchemaID,
		WireCodec:          v.WireCodec,
		Attempt:            v.Attempt,
		AttemptToken:       token,
		Owner:              v.Owner,
	}
	return freezeFanoutRenewRequest(d, description)
}

// freezeFanoutRenewRequest 业务作用：让真实分片观察和原本地owner共用同一续租坐标与配置摘要冻结规则，内部来源由各入口分别验证。
// 参数说明：
// - d：原精确Worker声明，不从公开描述恢复。
// - description：已由原私有观察或领取链核对的控制身份，不含业务正文。
// 返回：固定三键四参数及有界摘要；坐标或材料预算异常拒绝，无时钟或持久副作用。
func freezeFanoutRenewRequest(d *executorDeclarationState, description FanoutRenewRequestDescription) (*FanoutRenewRequest, error) {
	k := &Keyspace{
		state: d.keyspace,
	}
	indices, err := k.Fanout(description.Bucket)
	if err != nil {
		return nil, ErrFanoutRenewRequest
	}
	shard, err := k.FanoutShard(description.FanoutID, description.Seq)
	if err != nil {
		return nil, ErrFanoutRenewRequest
	}
	description.Keys = [3]string{
		shard,
		indices.Leases,
		indices.Roots,
	}
	description.Arguments = [4]string{
		description.FanoutID + ":" + strconv.FormatInt(description.Seq, 10),
		description.Owner,
		strconv.FormatInt(description.AttemptToken, 10),
		strconv.FormatInt(d.config.LeaseMillis, 10),
	}
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutRenewRequestDescription
	}{
		Config:  d.config,
		Request: description,
	})
	if err != nil || len(material) > MaxFanoutRenewRequestBytes-64 {
		return nil, ErrFanoutRenewRequest
	}
	digest := sha256.Sum256(material)
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutRenewRequest{
		state: &fanoutRenewRequestState{
			declaration: d,
			config:      d.config,
			description: description,
		},
	}, nil
}

// ResolveRenewRequest 业务作用：找回续租请求的原精确声明与函数，公开同形或另一声明不能改变本地业务绑定。
// 参数说明：
// - request：本私有来源、完整运行参数和原FANOUT_ONLY声明形成的冻结续租请求。
// 返回：独立声明wrapper与原函数；空句柄、外来来源、完整配置不同或非原声明拒绝。不读取当前状态、续租、取得业务permit或运行Handler。
func (c *FanoutHandlerCatalog) ResolveRenewRequest(request *FanoutRenewRequest) (HandlerBinding, error) {
	if c == nil || c.state == nil {
		return HandlerBinding{}, ErrFanoutHandlerCatalog
	}
	if request == nil || request.state == nil || request.state.declaration == nil {
		return HandlerBinding{}, ErrFanoutRenewRequest
	}
	s := request.state
	if s.declaration.keyspace != c.state.profile.layout.keyspace || s.config != c.state.profile.description.Config {
		return HandlerBinding{}, ErrFanoutRenewRequest
	}
	binding, err := c.Resolve(s.description.WorkerName)
	if err != nil || binding.Declaration.state != s.declaration {
		return HandlerBinding{}, ErrFanoutRenewRequest
	}
	return binding, nil
}

// Description 业务作用：显式交付原分片续租的稳定控制材料，让宿主核对共同协议而不展开业务参数。
// 参数说明: 无。
// 返回：三键四参数、原身份及摘要的独立值副本；空请求拒绝，修改副本不改变私有绑定，不证明当前租约或本地窗口有效。
func (r *FanoutRenewRequest) Description() (FanoutRenewRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutRenewRequestDescription{}, ErrFanoutRenewRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不展开续租坐标、目标或token。
// 参数说明: 无。
// 返回：固定请求类别摘要。
func (r FanoutRenewRequest) String() string {
	return "job.FanoutRenewRequest"
}

// GoString 业务作用：详细格式化保持原续租请求材料私有。
// 参数说明: 无。
// 返回：固定类别，不读取持久事实。
func (r FanoutRenewRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式输出可关联分片与执行器的控制材料。
// 参数说明: 无。
// 返回：固定字符串属性，不发送续租或授予窗口。
func (r FanoutRenewRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
