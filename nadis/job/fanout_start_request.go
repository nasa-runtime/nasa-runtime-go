package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
)

const MaxFanoutStartRequestBytes = 32 * 1024

const fanoutInboxGroup = "redis-job-fanout"

var ErrFanoutStartRequest = errors.New("nadis/job: fanout start request rejected")

type FanoutStartRequestDescription struct {
	AcceptRequest FanoutAcceptRequestDescription
	Keys          [9]string
	Arguments     [23]string
	IntentDigest  string
}

type FanoutStartRequest struct {
	state *fanoutStartRequestState
}

type fanoutStartRequestState struct {
	receivedOrigin bool
	accept         *fanoutAcceptRequestState
	description    FanoutStartRequestDescription
}

// NewFanoutStartRequest 业务作用：沿原接收请求冻结分片领取的同槽坐标与本地Worker期望，避免历史通知被改绑来源、函数合同或消息。
// 参数说明：
// - request：本profile原私有Keyspace、完整运行参数及FANOUT_ONLY声明形成的真实接收请求，构造期间不得并发替换wrapper。
// 返回：最多32KiB且不含参数正文的不可变原九键二十三参数；来源、配置或角色不成立整体拒绝，无Redis或时钟操作。不证明当前已接收，不建组、确认消息、取得permit或领取执行权。
func (p *RuntimeProfile) NewFanoutStartRequest(request *FanoutAcceptRequest) (*FanoutStartRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if request == nil || request.state == nil || request.state.notification == nil {
		return nil, ErrFanoutStartRequest
	}
	s := p.state
	a := request.state
	n := a.notification
	// 相同公开合同不能代替原私有来源；指纹外配置同样约束后续本地责任。
	if n.keyspace != s.layout.keyspace || n.config != s.description.Config || n.receiver == nil ||
		!n.receiver.description.FanoutCapable || n.receiver.definition.description.Trigger != TriggerFanoutOnly {
		return nil, ErrFanoutStartRequest
	}
	return s.freezeFanoutStartRequest(a, false)
}

// freezeFanoutStartRequest 业务作用：保持共同领取协议的坐标与预算，并将两条私有定位链的意图独立冻结。
// 参数说明：
// - a：对应入口已核对来源、完整配置和状态边界的私有通知定位。
// - receivedOrigin：仅真实RECEIVED观察入口为真，允许保留当前唤醒计数，不声明存在历史首次接收请求。
// 返回：原九键二十三参数与最多32KiB的独立控制；过量拒绝，构造不读取当前权威或借用Source。
func (s *runtimeProfileState) freezeFanoutStartRequest(a *fanoutAcceptRequestState, receivedOrigin bool) (*FanoutStartRequest, error) {
	n := a.notification
	k := &Keyspace{
		state: n.keyspace,
	}
	d := n.description
	indexes, err := k.Fanout(d.Bucket)
	if err != nil {
		return nil, ErrFanoutStartRequest
	}
	config := n.config
	r := d.Receiver
	description := FanoutStartRequestDescription{
		AcceptRequest: a.description,
		Keys: [9]string{
			d.Keys[1],
			indexes.Leases,
			d.Keys[3],
			d.Keys[0],
			d.Keys[2],
			d.Keys[0],
			d.Keys[4],
			indexes.Completion,
			d.Keys[0],
		},
		Arguments: [23]string{
			r.WorkerName,
			d.ShardRunID,
			r.Identity.ExecutorID,
			d.MessageID,
			strconv.FormatInt(config.LeaseMillis, 10),
			"PARALLEL",
			"0",
			strconv.FormatInt(config.MinScanIntervalMillis, 10),
			fanoutInboxGroup,
			strconv.FormatInt(config.FanoutRetentionMillis, 10),
			"FANOUT",
			r.Identity.NodeIdentity,
			strconv.FormatInt(d.AssignmentEpoch, 10),
			d.FanoutID,
			strconv.FormatInt(d.Seq, 10),
			d.ExecutionKey,
			"",
			"",
			r.Qualifier,
			strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
			strconv.FormatInt(r.ContractRevision, 10),
			r.SchemaID,
			r.WireCodecs,
		},
	}
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutStartRequestDescription
	}{
		Config:  config,
		Request: description,
	})
	// 最终摘要也属于交付材料，预留SHA-256十六进制的64字节，不能在封闭预算后再增加字段长度。
	if err != nil || len(material) > MaxFanoutStartRequestBytes-64 {
		return nil, ErrFanoutStartRequest
	}
	domain := "fanout_start_request"
	if receivedOrigin {
		domain = "fanout_received_start_request"
	}
	digest := framedJobDigest(domain, s.layout.description.Fingerprint, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutStartRequest{
		state: &fanoutStartRequestState{
			receivedOrigin: receivedOrigin,
			accept:         a,
			description:    description,
		},
	}, nil
}

// NewStartRequest 业务作用：将分片领取材料继续绑定到本catalog的精确原声明，防止同名合同选择另一业务函数。
// 参数说明：
// - request：由本catalog原声明形成的真实接收请求；历史请求不证明当前持久接收状态。
// 返回：冻结原领取请求或固定拒绝；纯构造不占Source或业务容量。owner停止后仍只交付历史数据，不改变停止或旧未决责任。
func (c *FanoutHandlerCatalog) NewStartRequest(request *FanoutAcceptRequest) (*FanoutStartRequest, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	if request == nil || request.state == nil {
		return nil, ErrFanoutStartRequest
	}
	frozen := &FanoutHandlerCatalog{
		state: c.state,
	}
	a := request.state
	if _, err := frozen.bindNotification(a.notification); err != nil {
		return nil, err
	}
	return (&RuntimeProfile{
		state: frozen.state.profile,
	}).NewFanoutStartRequest(&FanoutAcceptRequest{
		state: a,
	})
}

// ResolveStartRequest 业务作用：从冻结领取请求找回同catalog原声明和函数引用，避免公开材料替代本地绑定关系。
// 参数说明：
// - request：原私有接收链或已接收通知定位链形成的领取请求，不从JSON或公开描述恢复。
// 返回：独立声明wrapper和原函数；空句柄、外来来源或不同原声明拒绝。不确认当前租约或执行Handler。
func (c *FanoutHandlerCatalog) ResolveStartRequest(request *FanoutStartRequest) (HandlerBinding, error) {
	if request == nil || request.state == nil || request.state.accept == nil {
		return HandlerBinding{}, ErrFanoutStartRequest
	}
	return c.bindNotification(request.state.accept.notification)
}

// Description 业务作用：显式交付原领取坐标、完整元数据见证及Worker期望的独立值，供宿主核对共同协议。
// 参数说明: 无。
// 返回：原九键二十三参数、关联接收定位和定长摘要；数组及嵌套描述均按值复制。空请求拒绝，修改副本不能改变原请求或授予执行权。
func (r *FanoutStartRequest) Description() (FanoutStartRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutStartRequestDescription{}, ErrFanoutStartRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持分片、节点、消息与合同材料私有。
// 参数说明: 无。
// 返回：固定领取请求类别，不展开原证据。
func (r FanoutStartRequest) String() string {
	return "job.FanoutStartRequest"
}

// GoString 业务作用：详细格式化仍保持原领取材料不透明。
// 参数说明: 无。
// 返回：固定类别摘要，不推断持久领取事实。
func (r FanoutStartRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开可关联分片与执行器的材料。
// 参数说明: 无。
// 返回：固定字符串属性，不触发读取、确认消息或业务执行。
func (r FanoutStartRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
