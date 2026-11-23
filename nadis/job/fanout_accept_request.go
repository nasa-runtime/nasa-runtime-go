package job

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

const MaxFanoutAcceptRequestBytes = 16 * 1024

var ErrFanoutAcceptRequest = errors.New("nadis/job: fanout accept request rejected")

type FanoutAcceptRequestDescription struct {
	Notification            FanoutNotificationDescription
	RootRunID               string
	SnapshotID              string
	ShardTotal              int32
	WireCodec               WireCodec
	ParameterBytes          int
	ParameterDigest         string
	AssignmentCount         int32
	ReceiptRetryCount       int32
	ReadyWakeupCount        int32
	OriginExecutorID        string
	ReceiptDeadlineAt       int64
	TargetHeartbeatRevision int64
	Keys                    [5]string
	Arguments               [12]string
	InboxKey                string
	NotifyChannel           string
	IntentDigest            string
}

type FanoutAcceptRequest struct {
	state *fanoutAcceptRequestState
}

type fanoutAcceptRequestState struct {
	notification *fanoutNotificationState
	description  FanoutAcceptRequestDescription
	priorAttempt int32
	priorToken   int64
}

// NewFanoutAcceptRequest 业务作用：将初投或改派后当前代次的通知与待接收观察绑定为有界请求，保留原物理分片历史。
// 参数说明：
// - notification：本运行配置和本地Fanout接收者形成的真实通知定位。
// - observed：同私有Layout读取的完整AWAITING_RECEIPT分片，调用期间不得并发替换输入wrapper。
// 返回：冻结原五键十二参数及有界元数据；来源、配置、目标、合同、消息、状态或参数预算不成立拒绝。不保留参数正文，不占Source、读时钟、访问Redis、确认消息、接收或执行分片。
func (p *RuntimeProfile) NewFanoutAcceptRequest(notification *FanoutNotification, observed *FanoutShardRecord) (*FanoutAcceptRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if observed == nil || observed.description == nil {
		return nil, ErrFanoutAcceptRequest
	}
	o := observed.description
	// 旧尝试仅能随无权威的新代次接续，任何残留 token、租约或 Ready 都不得成为待接收定位。
	if o.State != StateAwaitingReceipt || o.Attempt < 0 || (o.AssignmentEpoch == 0 && o.Attempt != 0) || o.AttemptToken != "" || o.Owner != "" ||
		o.LeaseUntil != 0 || o.StartVisibleAt != 0 {
		return nil, ErrFanoutAcceptRequest
	}
	if o.AssignmentEpoch > 0 && (o.AssignmentCount < 1 || int64(o.AssignmentCount)-1 > o.AssignmentEpoch || o.ReadyWakeupCount != 0) {
		return nil, ErrFanoutAcceptRequest
	}
	return p.state.freezeFanoutAcceptReference(notification, observed, "fanout_accept_request")
}

// freezeFanoutAcceptReference 业务作用：共享冻结通知的不可变定位和参数见证，使不同状态入口保持同一来源与合同约束。
// 参数说明：
// - notification：原私有来源、完整配置与本地声明绑定的通知。
// - observed：对应入口已核对状态的同源完整投影，调用期间不得并发替换。
// - intentDomain：内部入口固定的意图类别，区分首次接收与已接收定位，不能作为授权证据。
// 返回：仅保存有界元数据及参数摘要的私有定位；身份、配置、合同或预算不成立拒绝，不访问Redis或把历史状态提升为当前权威。
func (s *runtimeProfileState) freezeFanoutAcceptReference(notification *FanoutNotification, observed *FanoutShardRecord, intentDomain string) (*FanoutAcceptRequest, error) {
	if s == nil {
		return nil, ErrRuntimeProfile
	}
	if notification == nil || notification.state == nil || observed == nil || observed.description == nil {
		return nil, ErrFanoutAcceptRequest
	}
	n := notification.state
	// 相同公开布局和记录字段不能替代原私有来源，否则外来观察会被绑定到本地写坐标。
	if n.keyspace != s.layout.keyspace || n.config != s.description.Config || observed.keyspace != n.keyspace {
		return nil, ErrFanoutAcceptRequest
	}
	d := n.description
	r := d.Receiver
	o := observed.description
	if o.Qualifier != r.Qualifier || o.Namespace != r.Namespace || o.ProtocolVersion != s.layout.description.ProtocolVersion ||
		o.Bucket != d.Bucket || o.FanoutID != d.FanoutID || o.Seq != d.Seq || int64(o.ShardIndex) != d.Seq ||
		o.ShardTotal <= 0 || o.ShardTotal > MaxSnapshotMembers || d.Seq >= int64(o.ShardTotal) ||
		o.AssignmentEpoch != d.AssignmentEpoch || o.InboxMessageID != d.MessageID || o.ExecutionKey != d.ExecutionKey ||
		o.TargetNodeIdentity != r.Identity.NodeIdentity || o.TargetStartupID != r.Identity.StartupID ||
		o.WorkerName != r.WorkerName || o.ContractRevision != r.ContractRevision || o.SchemaID != r.SchemaID ||
		!canonicalRunID(o.RootRunID) || !canonicalRunID(o.SnapshotID) {
		return nil, ErrFanoutAcceptRequest
	}
	codec, err := o.WireCodec.WireName()
	if err != nil || !strings.Contains(","+r.WireCodecs+",", ","+codec+",") {
		return nil, ErrFanoutAcceptRequest
	}
	// 通知定位仍须具有原投递截止和目标修订，缺少这些控制不能形成后续当前权威的比较基准。
	if o.ReceiptDeadlineAt <= 0 || o.TargetHeartbeatRevision <= 0 || o.AssignmentCount <= 0 {
		return nil, ErrFanoutAcceptRequest
	}
	parts := strings.Split(o.OriginExecutorID, ":")
	if len(parts) != 3 {
		return nil, ErrFanoutAcceptRequest
	}
	origin, err := NewExecutorIdentity(parts[0], parts[1], parts[2])
	if err != nil || origin.state.description.ExecutorID != o.OriginExecutorID {
		return nil, ErrFanoutAcceptRequest
	}
	// 原读路径已流式验证规范Base64，只计算真实字节数，避免为纯请求复制或再次解码大正文。
	parameterBytes := len(o.ParameterPayload) / 4 * 3
	if strings.HasSuffix(o.ParameterPayload, "==") {
		parameterBytes -= 2
	} else if strings.HasSuffix(o.ParameterPayload, "=") {
		parameterBytes--
	}
	if parameterBytes < 0 || parameterBytes > int(n.config.MaxParameterBytes) {
		return nil, ErrFanoutAcceptRequest
	}
	// 固定缓冲分段绑定原规范编码正文，只保留定长见证；避免整份编码副本，也不能把同长度的另一参数当成原参数。
	payloadHash := sha256.New()
	var payloadBuffer [4096]byte
	for offset := 0; offset < len(o.ParameterPayload); {
		size := copy(payloadBuffer[:], o.ParameterPayload[offset:])
		_, _ = payloadHash.Write(payloadBuffer[:size])
		offset += size
	}
	k := &Keyspace{
		state: n.keyspace,
	}
	channel, err := k.FanoutReceiptChannel(d.Bucket, o.OriginExecutorID)
	if err != nil {
		return nil, ErrFanoutAcceptRequest
	}
	publish := "SPUBLISH"
	if d.PubSubMode == PubSubBroadcast {
		publish = "PUBLISH"
	}
	description := FanoutAcceptRequestDescription{
		Notification:            d,
		RootRunID:               strings.Clone(o.RootRunID),
		SnapshotID:              strings.Clone(o.SnapshotID),
		ShardTotal:              o.ShardTotal,
		WireCodec:               o.WireCodec,
		ParameterBytes:          parameterBytes,
		ParameterDigest:         hex.EncodeToString(payloadHash.Sum(nil)),
		AssignmentCount:         o.AssignmentCount,
		ReceiptRetryCount:       o.ReceiptRetryCount,
		ReadyWakeupCount:        o.ReadyWakeupCount,
		OriginExecutorID:        strings.Clone(o.OriginExecutorID),
		ReceiptDeadlineAt:       o.ReceiptDeadlineAt,
		TargetHeartbeatRevision: o.TargetHeartbeatRevision,
		Keys: [5]string{
			d.Keys[0],
			d.Keys[1],
			d.Keys[2],
			d.Keys[3],
			channel,
		},
		Arguments: [12]string{
			d.FanoutID,
			strconv.FormatInt(d.Seq, 10),
			r.Identity.NodeIdentity,
			r.Identity.ExecutorID,
			strconv.FormatInt(d.AssignmentEpoch, 10),
			strconv.FormatInt(n.config.MinScanIntervalMillis, 10),
			publish,
			r.Qualifier,
			strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
			strconv.FormatInt(r.ContractRevision, 10),
			r.SchemaID,
			r.WireCodecs,
		},
		InboxKey:      d.Keys[4],
		NotifyChannel: d.Keys[5],
	}
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutAcceptRequestDescription
	}{
		Config:  n.config,
		Request: description,
	})
	if err != nil || len(material) > MaxFanoutAcceptRequestBytes {
		return nil, ErrFanoutAcceptRequest
	}
	identity := []string{intentDomain, s.layout.description.Fingerprint, string(material)}
	var priorToken int64
	if d.AssignmentEpoch > 0 {
		// 新通知保持同一物理分片的旧尝试历史，后继动作不能因改派让之前的执行次数消失。
		identity = append(identity, strconv.FormatInt(int64(o.Attempt), 10))
		if o.AttemptToken != "" {
			// 同代次重试冻结真实退出的 token，下一动作不能采用另一场执行的控制坐标。
			token, err := runRecordInteger(o.AttemptToken)
			if err != nil || token <= 0 || o.Attempt == 0 || strconv.FormatInt(token, 10) != o.AttemptToken {
				return nil, ErrFanoutAcceptRequest
			}
			priorToken = token
			identity = append(identity, o.AttemptToken)
		}
	}
	digest := framedJobDigest(identity...)
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutAcceptRequest{
		state: &fanoutAcceptRequestState{
			notification: n,
			description:  description,
			priorAttempt: o.Attempt,
			priorToken:   priorToken,
		},
	}, nil
}

// Description 业务作用：显式交付接收原请求的独立值副本，历史截止不按本地时钟续期。
// 参数说明: 无。
// 返回：完整元数据、原五键十二参数和通知定位；空句柄拒绝。当前根、分片、登记、消息和回执仍须在持久动作中复验。
func (r *FanoutAcceptRequest) Description() (FanoutAcceptRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutAcceptRequestDescription{}, ErrFanoutAcceptRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持分片、目标与接收坐标私有。
// 参数说明: 无。
// 返回：固定请求类别，不发出接收动作。
func (r FanoutAcceptRequest) String() string {
	return "job.FanoutAcceptRequest"
}

// GoString 业务作用：详细格式化不展开原通知和合同材料。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutAcceptRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录原消息、目标或接收坐标。
// 参数说明: 无。
// 返回：固定字符串属性，不证明已接收持久分片。
func (r FanoutAcceptRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
