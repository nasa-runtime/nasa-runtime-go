package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
)

const MaxFanoutCapacityDeferRequestBytes = 32 * 1024

var ErrFanoutCapacityDeferRequest = errors.New("nadis/job: fanout capacity deferral request rejected")

type FanoutCapacityDeferRequestDescription struct {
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
	Attempt            int32
	AttemptToken       string
	WorkerName         string
	ContractRevision   int64
	SchemaID           string
	WireCodec          WireCodec
	Keys               [3]string
	Arguments          [8]string
	IntentDigest       string
}

type FanoutCapacityDeferRequest struct {
	state *fanoutCapacityDeferRequestState
}

type fanoutCapacityDeferRequestState struct {
	declaration *executorDeclarationState
	config      RuntimeConfig
	description FanoutCapacityDeferRequestDescription
	messageID   string
}

// NewCapacityDeferRequest 业务作用：沿本catalog原Worker及真实RECEIVED观察冻结容量延后意图，不把执行槽不足归为目标失联。
// 参数说明：
// - observed：同私有Keyspace的完整RECEIVED观察，历史材料只提供定位，不证明当前assignment仍可延后。
// 返回：最多32KiB且不含正文的原三键八参数CONTINUE请求；来源、目标、状态或合同不成立拒绝。纯构造不读时钟、访问Redis、建组、开放新容量窗口或改变执行权。
func (c *FanoutHandlerCatalog) NewCapacityDeferRequest(observed *FanoutShardRecord) (*FanoutCapacityDeferRequest, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	s := c.state
	if observed == nil || observed.description == nil || observed.keyspace != s.profile.layout.keyspace {
		return nil, ErrFanoutCapacityDeferRequest
	}
	v := *observed.description
	binding, err := c.Resolve(v.WorkerName)
	if err != nil {
		return nil, ErrFanoutCapacityDeferRequest
	}
	d := binding.Declaration.state
	identity := d.identity.description
	definition := d.definition.description
	// 只有本地原目标的未持权接收材料可形成容量意图；运行中owner不能借延后请求绕过租约和完成责任。
	if v.State != StateReceived || v.Owner != "" || v.LeaseUntil != 0 ||
		v.TargetNodeIdentity != identity.NodeIdentity || v.TargetStartupID != identity.StartupID ||
		!d.description.FanoutCapable || definition.Trigger != TriggerFanoutOnly || d.config != s.profile.description.Config ||
		v.ContractRevision != definition.ContractRevision || v.SchemaID != definition.SchemaID {
		return nil, ErrFanoutCapacityDeferRequest
	}
	allowed := false
	for _, codec := range definition.Codecs {
		if codec == v.WireCodec {
			allowed = true
			break
		}
	}
	if !allowed {
		return nil, ErrFanoutCapacityDeferRequest
	}
	var messageID string
	if v.AssignmentEpoch > 0 {
		// 改派后的消息独立于首投账，容量意图须绑定当前消息，不能延后后来替换的接收。
		if v.InboxMessageID == "" || v.AssignmentCount < 1 || int64(v.AssignmentCount)-1 > v.AssignmentEpoch {
			return nil, ErrFanoutCapacityDeferRequest
		}
		messageID = v.InboxMessageID
	}
	k := &Keyspace{state: d.keyspace}
	indices, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, ErrFanoutCapacityDeferRequest
	}
	shard, err := k.FanoutShard(v.FanoutID, v.Seq)
	if err != nil {
		return nil, ErrFanoutCapacityDeferRequest
	}
	root, err := k.FanoutRoot(v.FanoutID)
	if err != nil {
		return nil, ErrFanoutCapacityDeferRequest
	}
	config := d.config
	description := FanoutCapacityDeferRequestDescription{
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
		Attempt:            v.Attempt,
		AttemptToken:       v.AttemptToken,
		WorkerName:         v.WorkerName,
		ContractRevision:   v.ContractRevision,
		SchemaID:           v.SchemaID,
		WireCodec:          v.WireCodec,
		Keys:               [3]string{shard, indices.Ready, root},
		Arguments: [8]string{
			v.FanoutID,
			strconv.FormatInt(v.Seq, 10),
			identity.NodeIdentity,
			strconv.FormatInt(v.AssignmentEpoch, 10),
			strconv.FormatInt(config.MinScanIntervalMillis, 10),
			strconv.FormatInt(config.FanoutCapacityWaitMillis, 10),
			strconv.FormatInt(int64(config.ReadyMaxWakeups), 10),
			"CONTINUE",
		},
	}
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutCapacityDeferRequestDescription
		Message string `json:",omitempty"`
	}{
		Config:  config,
		Request: description,
		Message: messageID,
	})
	if err != nil || len(material) > MaxFanoutCapacityDeferRequestBytes-64 {
		return nil, ErrFanoutCapacityDeferRequest
	}
	digest := framedJobDigest("fanout_capacity_defer_request", s.profile.layout.description.Fingerprint, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutCapacityDeferRequest{state: &fanoutCapacityDeferRequestState{
		declaration: d,
		config:      config,
		description: description,
		messageID:   messageID,
	}}, nil
}

// ResolveCapacityDeferRequest 业务作用：从冻结容量意图找回精确原声明和函数，同名合同或公开材料不能改绑本地业务。
// 参数说明：
// - request：同私有来源、完整配置及本catalog原声明形成的容量延后请求。
// 返回：独立声明wrapper及原函数；空请求、来源、配置或原声明不成立拒绝，无时钟、Redis或业务调用。
func (c *FanoutHandlerCatalog) ResolveCapacityDeferRequest(request *FanoutCapacityDeferRequest) (HandlerBinding, error) {
	if c == nil || c.state == nil {
		return HandlerBinding{}, ErrFanoutHandlerCatalog
	}
	if request == nil || request.state == nil || request.state.declaration == nil {
		return HandlerBinding{}, ErrFanoutCapacityDeferRequest
	}
	s := request.state
	if s.declaration.keyspace != c.state.profile.layout.keyspace || s.config != c.state.profile.description.Config {
		return HandlerBinding{}, ErrFanoutCapacityDeferRequest
	}
	binding, err := c.Resolve(s.description.WorkerName)
	if err != nil || binding.Declaration.state != s.declaration {
		return HandlerBinding{}, ErrFanoutCapacityDeferRequest
	}
	return binding, nil
}

// Description 业务作用：显式交付容量延后的原控制坐标及有界历史见证，便于宿主核对请求而不展开参数正文。
// 参数说明: 无。
// 返回：三键八参数和稳定意图的独立值副本；空请求拒绝，修改副本不改变私有绑定或当前持久状态。
func (r *FanoutCapacityDeferRequest) Description() (FanoutCapacityDeferRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCapacityDeferRequestDescription{}, ErrFanoutCapacityDeferRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不展开容量意图、目标或历史分片材料。
// 参数说明: 无。
// 返回：固定请求类别，不读当前状态。
func (r FanoutCapacityDeferRequest) String() string {
	return "job.FanoutCapacityDeferRequest"
}

// GoString 业务作用：详细格式化仍保持容量控制材料及私有声明不透明。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCapacityDeferRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式输出容量意图和可关联目标身份。
// 参数说明: 无。
// 返回：固定字符串属性，不发持久命令或授予容量。
func (r FanoutCapacityDeferRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
