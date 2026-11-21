package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
)

const MaxFanoutSubscriptionPlanBytes = 32 * 1024

var ErrFanoutSubscriptionPlan = errors.New("nadis/job: fanout subscription plan rejected")

type FanoutSubscriptionPlan struct {
	state *fanoutSubscriptionPlanState
}

type FanoutSubscriptionPlanDescription struct {
	Runtime          RuntimeProfileDescription
	Identity         ExecutorIdentityDescription
	PubSubMode       PubSubMode
	SubscribeCommand string
	BucketCount      uint32
	ChannelCount     uint64
	IntentDigest     string
}

type FanoutSubscriptionBucketDescription struct {
	Bucket           uint32
	SubscribeCommand string
	Channels         [2]string
}

type fanoutSubscriptionPlanState struct {
	profile     *runtimeProfileState
	identity    *executorIdentityState
	description FanoutSubscriptionPlanDescription
}

// NewFanoutSubscriptionPlan 业务作用：冻结本来源全部固定桶的通知与回执寻址合同，为实际订阅确认提供不可改绑的历史输入。
// 参数说明：
// - identity：原构造器冻结的稳定节点及本次启动身份，普通根发起方也可准备回执频道，不要求本地Fanout Handler。
// 返回：最多32KiB材料的纯内存计划，桶频道惰性派生；空profile、空身份或未知模式拒绝。不订阅、登记、读时钟、占Source或授予generation与fanoutReady。
func (p *RuntimeProfile) NewFanoutSubscriptionPlan(identity *ExecutorIdentity) (*FanoutSubscriptionPlan, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if identity == nil || identity.state == nil {
		return nil, ErrExecutorIdentity
	}
	s := p.state
	command := ""
	switch s.description.Layout.PubSubMode {
	case PubSubSharded:
		command = "SSUBSCRIBE"
	case PubSubBroadcast:
		command = "SUBSCRIBE"
	default:
		return nil, ErrFanoutSubscriptionPlan
	}
	count := s.description.Layout.Keyspace.FanoutBucketCount
	description := FanoutSubscriptionPlanDescription{
		Runtime:          s.description,
		Identity:         identity.state.description,
		PubSubMode:       s.description.Layout.PubSubMode,
		SubscribeCommand: command,
		BucketCount:      count,
		ChannelCount:     uint64(count) * 2,
	}
	// 布局数量可处于完整整数域；只冻结标量，不以桶数扩容频道切片或将其窄化为int。
	material, err := json.Marshal(description)
	if err != nil || len(material) > MaxFanoutSubscriptionPlanBytes {
		return nil, ErrFanoutSubscriptionPlan
	}
	digest := framedJobDigest("fanout_subscription_plan", s.description.Fingerprint, string(material))
	if len(material)+hex.EncodedLen(len(digest)) > MaxFanoutSubscriptionPlanBytes {
		return nil, ErrFanoutSubscriptionPlan
	}
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutSubscriptionPlan{
		state: &fanoutSubscriptionPlanState{
			profile:     s,
			identity:    identity.state,
			description: description,
		},
	}, nil
}

// Description 业务作用：显式交付冻结布局、完整配置及两层接收身份，不将计划当作当前订阅确认。
// 参数说明: 无。
// 返回：独立标量快照；空计划拒绝。ChannelCount使用uint64保留完整桶数量，不表示已经建立相应连接或收到ACK。
func (p *FanoutSubscriptionPlan) Description() (FanoutSubscriptionPlanDescription, error) {
	if p == nil || p.state == nil {
		return FanoutSubscriptionPlanDescription{}, ErrFanoutSubscriptionPlan
	}
	return p.state.description, nil
}

// Bucket 业务作用：按固定桶惰性派生同slot的节点通知与本次启动回执频道，避免巨量布局枚举。
// 参数说明：
// - bucket：原FanoutBucketCount范围内的桶下标，不根据待处理FID改绑来源或节点。
// 返回：独立值与两元素数组，顺序固定为notify、receipt；越界或空计划拒绝。生成地址不订阅、占Source、读时钟或证明通道可用。
func (p *FanoutSubscriptionPlan) Bucket(bucket uint32) (FanoutSubscriptionBucketDescription, error) {
	if p == nil || p.state == nil || bucket >= p.state.description.BucketCount {
		return FanoutSubscriptionBucketDescription{}, ErrFanoutSubscriptionPlan
	}
	s := p.state
	k := &Keyspace{
		state: s.profile.layout.keyspace,
	}
	notify, err := k.FanoutNotifyChannel(bucket, s.identity.description.NodeIdentity)
	if err != nil {
		return FanoutSubscriptionBucketDescription{}, ErrFanoutSubscriptionPlan
	}
	receipt, err := k.FanoutReceiptChannel(bucket, s.identity.description.ExecutorID)
	if err != nil {
		return FanoutSubscriptionBucketDescription{}, ErrFanoutSubscriptionPlan
	}
	return FanoutSubscriptionBucketDescription{
		Bucket:           bucket,
		SubscribeCommand: s.description.SubscribeCommand,
		Channels: [2]string{
			notify,
			receipt,
		},
	}, nil
}

// String 业务作用：默认格式化不展开来源、节点、启动或频道计划。
// 参数说明: 无。
// 返回：固定计划类别，读取配置须显式调用Description。
func (p FanoutSubscriptionPlan) String() string {
	return "job.FanoutSubscriptionPlan"
}

// GoString 业务作用：详细格式化仍保持订阅准备材料私有。
// 参数说明: 无。
// 返回：固定计划类别，不枚举桶或查询Redis。
func (p FanoutSubscriptionPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式记录部署身份、指纹或订阅频道。
// 参数说明: 无。
// 返回：固定字符串属性，不交付订阅就绪事实。
func (p FanoutSubscriptionPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
