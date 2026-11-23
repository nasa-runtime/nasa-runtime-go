package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

const MaxFanoutReadyPromotionRequestBytes = 32 * 1024

var ErrFanoutReadyPromotionRequest = errors.New("nadis/job: fanout ready promotion request rejected")

type fanoutReadyPromotionRequestState struct {
	keyspace       *keyspaceState
	config         RuntimeConfig
	description    FanoutReadyPromotionRequestDescription
	reopenCapacity bool
}

// NewFanoutReadyPromotionRequest 业务作用：冻结已接收分片的原目标唤醒意图，历史观察不能代替当前发送许可。
// 参数说明：
// - root：同私有Keyspace的已提交或等待根观察，提供原业务合同与失败策略。
// - shard：同原根的RECEIVED观察，保留原消息、分配及接收重发、容量唤醒和业务重试历史。
// 返回：最多32KiB的三键八参数纯请求；来源、状态或合同不相容时拒绝，不读时钟、占用Source、访问Redis、记录日志、发送通知或取得执行权。
func (p *RuntimeProfile) NewFanoutReadyPromotionRequest(root *FanoutRootRecord, shard *FanoutShardRecord) (*FanoutReadyPromotionRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if root == nil || root.description == nil || shard == nil || shard.description == nil ||
		root.keyspace != s.layout.keyspace || shard.keyspace != s.layout.keyspace {
		return nil, ErrFanoutReadyPromotionRequest
	}
	r, v := root.description, shard.description
	// 唤醒只定位尚未持权的同一业务分片；运行中owner、另一根或不完整历史不能借纯材料重新进入调度。
	if (r.State != FanoutRootCommitted && r.State != FanoutRootWaitingChildren) ||
		v.State != StateReceived || v.Owner != "" || v.LeaseUntil != 0 || v.InboxMessageID == "" || v.StartVisibleAt <= 0 ||
		r.FanoutID != v.FanoutID || r.RootRunID != v.RootRunID || r.ShardTotal != v.ShardTotal ||
		r.WorkerName != v.WorkerName || r.ContractRevision != v.ContractRevision || r.SchemaID != v.SchemaID || r.WireCodec != v.WireCodec ||
		v.Seq < 0 || v.Seq >= int64(r.ShardTotal) || v.AssignmentEpoch < 0 || v.AssignmentCount <= 0 ||
		v.Attempt < 0 || v.ReceiptRetryCount < 0 || v.ReadyWakeupCount < 0 {
		return nil, ErrFanoutReadyPromotionRequest
	}
	reassigned := v.AssignmentEpoch > 0
	// 改派首次待领保留旧尝试但没有本代次 token；同代次重试则保留真实退出的 token。
	if v.AttemptToken == "" {
		if v.Attempt > 0 && !reassigned {
			return nil, ErrFanoutReadyPromotionRequest
		}
	} else {
		token, err := runRecordInteger(v.AttemptToken)
		if v.Attempt == 0 || err != nil || token <= 0 || strconv.FormatInt(token, 10) != v.AttemptToken {
			return nil, ErrFanoutReadyPromotionRequest
		}
	}
	k := &Keyspace{
		state: s.layout.keyspace,
	}
	indexes, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, ErrFanoutReadyPromotionRequest
	}
	shardKey, err := k.FanoutShard(v.FanoutID, v.Seq)
	if err != nil {
		return nil, ErrFanoutReadyPromotionRequest
	}
	channel, err := k.FanoutNotifyChannel(v.Bucket, v.TargetNodeIdentity)
	if err != nil {
		return nil, ErrFanoutReadyPromotionRequest
	}
	publish, err := s.layout.description.PubSubMode.PublishCommand()
	if err != nil {
		return nil, ErrFanoutReadyPromotionRequest
	}
	policy, err := r.FailurePolicy.WireName()
	if err != nil {
		return nil, ErrFanoutReadyPromotionRequest
	}
	config := s.description.Config
	// 只保留有界控制字符串，不让请求通过原观察或短子串继续持有业务正文。
	d := FanoutReadyPromotionRequestDescription{
		Qualifier:               strings.Clone(v.Qualifier),
		Namespace:               strings.Clone(v.Namespace),
		Bucket:                  v.Bucket,
		ProtocolVersion:         v.ProtocolVersion,
		FanoutID:                strings.Clone(v.FanoutID),
		RootRunID:               strings.Clone(v.RootRunID),
		RootAttempt:             r.RootAttempt,
		RootJobName:             strings.Clone(r.RootJobName),
		RootScheduleShard:       r.RootScheduleShard,
		SnapshotID:              strings.Clone(v.SnapshotID),
		Seq:                     v.Seq,
		ShardTotal:              v.ShardTotal,
		ExecutionKey:            strings.Clone(v.ExecutionKey),
		WorkerName:              strings.Clone(v.WorkerName),
		ContractRevision:        v.ContractRevision,
		SchemaID:                strings.Clone(v.SchemaID),
		WireCodec:               v.WireCodec,
		TargetNodeIdentity:      strings.Clone(v.TargetNodeIdentity),
		TargetStartupID:         strings.Clone(v.TargetStartupID),
		TargetHeartbeatRevision: v.TargetHeartbeatRevision,
		OriginExecutorID:        strings.Clone(v.OriginExecutorID),
		AssignmentEpoch:         v.AssignmentEpoch,
		AssignmentCount:         v.AssignmentCount,
		InboxMessageID:          strings.Clone(v.InboxMessageID),
		Attempt:                 v.Attempt,
		AttemptToken:            strings.Clone(v.AttemptToken),
		ReceiptRetryCount:       v.ReceiptRetryCount,
		ReceiptDeadlineAt:       v.ReceiptDeadlineAt,
		ReadyWakeupCount:        v.ReadyWakeupCount,
		StartVisibleAt:          v.StartVisibleAt,
		ReadyMaxWakeups:         config.ReadyMaxWakeups,
		MinScanIntervalMillis:   config.MinScanIntervalMillis,
		MaxScanIntervalMillis:   config.MaxScanIntervalMillis,
		FailurePolicy:           r.FailurePolicy,
		Keys: [3]string{
			shardKey,
			indexes.Ready,
			channel,
		},
		Arguments: [8]string{
			strings.Clone(v.FanoutID),
			strconv.FormatInt(v.Seq, 10),
			strconv.FormatInt(v.AssignmentEpoch, 10),
			strconv.FormatInt(int64(config.ReadyMaxWakeups), 10),
			strconv.FormatInt(config.MinScanIntervalMillis, 10),
			publish,
			policy,
			strconv.FormatInt(config.MaxScanIntervalMillis, 10),
		},
	}
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutReadyPromotionRequestDescription
	}{
		Config:  config,
		Request: d,
	})
	if err != nil || len(material) > MaxFanoutReadyPromotionRequestBytes-64 {
		return nil, ErrFanoutReadyPromotionRequest
	}
	digest := framedJobDigest("fanout_ready_promotion_request", s.layout.description.Fingerprint, string(material))
	d.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutReadyPromotionRequest{state: &fanoutReadyPromotionRequestState{
		keyspace:    s.layout.keyspace,
		config:      config,
		description: d,
	}}, nil
}
