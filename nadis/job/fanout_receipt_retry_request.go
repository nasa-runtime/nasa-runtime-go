package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

const MaxFanoutReceiptRetryRequestBytes = 32 * 1024

var ErrFanoutReceiptRetryRequest = errors.New("nadis/job: fanout receipt retry request rejected")

type fanoutReceiptRetryRequestState struct {
	keyspace                *keyspaceState
	config                  RuntimeConfig
	description             FanoutReceiptRetryRequestDescription
	targetHeartbeatRevision int64
}

// NewFanoutReceiptRetryRequest 业务作用：沿原根冻结策略和当前分片定位观察形成回执重发意图，不把索引候选或历史读取当作发送权。
// 参数说明：
// - root：同私有Keyspace的完整已提交或等待根观察，提供创建时冻结的回执策略。
// - shard：同原根的AWAITING_RECEIPT分片观察，保持真实目标、assignment及inbox消息。
// 返回：最多32KiB的三键八参数纯请求；来源、状态或合同不相容拒绝，无时钟、Source、Redis、日志、登记、通知或后台副作用。
func (p *RuntimeProfile) NewFanoutReceiptRetryRequest(root *FanoutRootRecord, shard *FanoutShardRecord) (*FanoutReceiptRetryRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if root == nil || root.description == nil || shard == nil || shard.description == nil ||
		root.keyspace != s.layout.keyspace || shard.keyspace != s.layout.keyspace {
		return nil, ErrFanoutReceiptRetryRequest
	}
	r, v := root.description, shard.description
	// 纯观察只能冻结同一原业务合同，取消、持权或另一目标阶段不能借重发材料绕过各自责任。
	if (r.State != FanoutRootCommitted && r.State != FanoutRootWaitingChildren) ||
		v.State != StateAwaitingReceipt || v.Owner != "" || v.LeaseUntil != 0 || v.InboxMessageID == "" ||
		r.FanoutID != v.FanoutID || r.RootRunID != v.RootRunID || r.ShardTotal != v.ShardTotal ||
		r.WorkerName != v.WorkerName || r.ContractRevision != v.ContractRevision || r.SchemaID != v.SchemaID || r.WireCodec != v.WireCodec ||
		v.Seq < 0 || v.Seq >= int64(r.ShardTotal) {
		return nil, ErrFanoutReceiptRetryRequest
	}
	k := &Keyspace{
		state: s.layout.keyspace,
	}
	indexes, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, ErrFanoutReceiptRetryRequest
	}
	shardKey, err := k.FanoutShard(v.FanoutID, v.Seq)
	if err != nil {
		return nil, ErrFanoutReceiptRetryRequest
	}
	channel, err := k.FanoutNotifyChannel(v.Bucket, v.TargetNodeIdentity)
	if err != nil {
		return nil, ErrFanoutReceiptRetryRequest
	}
	publish, err := s.layout.description.PubSubMode.PublishCommand()
	if err != nil {
		return nil, ErrFanoutReceiptRetryRequest
	}
	policy, err := r.FailurePolicy.WireName()
	if err != nil {
		return nil, ErrFanoutReceiptRetryRequest
	}
	// 只复制有界控制字符串，不把完整分片观察或其业务正文缓冲留在请求生命周期内。
	d := FanoutReceiptRetryRequestDescription{
		Qualifier:            strings.Clone(v.Qualifier),
		Namespace:            strings.Clone(v.Namespace),
		Bucket:               v.Bucket,
		ProtocolVersion:      v.ProtocolVersion,
		FanoutID:             strings.Clone(v.FanoutID),
		RootRunID:            strings.Clone(v.RootRunID),
		RootAttempt:          r.RootAttempt,
		RootJobName:          strings.Clone(r.RootJobName),
		RootScheduleShard:    r.RootScheduleShard,
		SnapshotID:           strings.Clone(v.SnapshotID),
		Seq:                  v.Seq,
		ShardTotal:           v.ShardTotal,
		ExecutionKey:         strings.Clone(v.ExecutionKey),
		WorkerName:           strings.Clone(v.WorkerName),
		ContractRevision:     v.ContractRevision,
		SchemaID:             strings.Clone(v.SchemaID),
		WireCodec:            v.WireCodec,
		TargetNodeIdentity:   strings.Clone(v.TargetNodeIdentity),
		TargetStartupID:      strings.Clone(v.TargetStartupID),
		AssignmentEpoch:      v.AssignmentEpoch,
		AssignmentCount:      v.AssignmentCount,
		InboxMessageID:       strings.Clone(v.InboxMessageID),
		ReceiptRetryCount:    v.ReceiptRetryCount,
		ReceiptDeadlineAt:    v.ReceiptDeadlineAt,
		ReceiptMaxRetries:    r.ReceiptMaxRetries,
		ReceiptTimeoutMillis: r.ReceiptTimeoutMillis,
		FailurePolicy:        r.FailurePolicy,
		Keys: [3]string{
			shardKey,
			indexes.Receipts,
			channel,
		},
		Arguments: [8]string{
			strings.Clone(v.FanoutID),
			strconv.FormatInt(v.Seq, 10),
			strconv.FormatInt(v.AssignmentEpoch, 10),
			strconv.FormatInt(int64(r.ReceiptMaxRetries), 10),
			strconv.FormatInt(r.ReceiptTimeoutMillis, 10),
			publish,
			policy,
			strconv.FormatInt(s.description.Config.MaxScanIntervalMillis, 10),
		},
	}
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutReceiptRetryRequestDescription
	}{
		Config:  s.description.Config,
		Request: d,
	})
	if err != nil || len(material) > MaxFanoutReceiptRetryRequestBytes-64 {
		return nil, ErrFanoutReceiptRetryRequest
	}
	digest := framedJobDigest("fanout_receipt_retry_request", s.layout.description.Fingerprint, string(material))
	d.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutReceiptRetryRequest{state: &fanoutReceiptRetryRequestState{
		keyspace:                s.layout.keyspace,
		config:                  s.description.Config,
		description:             d,
		targetHeartbeatRevision: v.TargetHeartbeatRevision,
	}}, nil
}
