package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
)

const MaxFanoutDeliveryPlanBytes = 32 * 1024 * 1024
const MaxFanoutDeliveryBatchBytes = 4 * 1024 * 1024

var (
	ErrFanoutDeliveryPlan         = errors.New("nadis/job: initial fanout delivery plan rejected")
	ErrFanoutDeliveryBatchRequest = errors.New("nadis/job: initial fanout delivery batch declaration rejected")
)

type FanoutDeliveryTarget struct {
	Seq                     int64
	AssignmentEpoch         int64
	ShardRunID              string
	ExecutionKey            string
	TargetNodeIdentity      string
	TargetStartupID         string
	TargetHeartbeatRevision int64
	OriginExecutorID        string
}

type FanoutDeliveryPlanDescription struct {
	WaitingRequest      FanoutRootWaitingRequestDescription
	WaitingConfirmation FanoutRootWaitingResultDescription
	Beginning           FanoutBeginRequestDescription
	ShardTotal          int32
	BatchSize           int32
	BatchCount          int32
	PubSubMode          PubSubMode
	PublishCommand      string
	Targets             []FanoutDeliveryTarget
	Keys                []string
	IntentDigest        string
}

type FanoutDeliveryPlan struct {
	state *fanoutDeliveryPlanState
}

type fanoutDeliveryPlanState struct {
	waiting     *fanoutRootWaitingRequestState
	config      RuntimeConfig
	description FanoutDeliveryPlanDescription
}

// NewFanoutDeliveryPlan 业务作用：从真实普通根等待确认冻结首次分片投递的原目标和固定等待窗口，不让桶提交或公开观察代替普通根完成权威。
// 参数说明：
// - waiting：本私有来源与完整配置下的WAITING_CHILDREN成功或采用确认，保留原Commit、Begin与快照链。
// 返回：最多32MiB的纯内存计划；来源、完整确认、原身份或有界成员不一致拒绝。不读时钟、占Source、访问Redis、建inbox、发通知、推进游标或清旧Unknown；当前assignment须由后续持久入口重新复验。
func (p *RuntimeProfile) NewFanoutDeliveryPlan(waiting *FanoutRootWaitingResult) (*FanoutDeliveryPlan, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if waiting == nil || waiting.description == nil || waiting.waiting == nil || waiting.waiting.committed == nil {
		return nil, ErrFanoutDeliveryPlan
	}
	w, ack := waiting.waiting, *waiting.description
	c := w.committed
	if c.begun == nil || c.begun.prepared == nil || c.begun.prepared.declaration == nil || c.begun.prepared.snapshot == nil {
		return nil, ErrFanoutDeliveryPlan
	}
	b := c.begun
	snapshot := b.prepared.snapshot
	// 等待确认与全部原私有材料必须属于同一来源，不能借相同公开指纹或跨配置材料开放另一来源的投递。
	if b.prepared.declaration.keyspace != s.layout.keyspace || snapshot.keyspace != s.layout.keyspace || c.config != s.description.Config || b.config != s.description.Config || b.prepared.config != s.description.Config || snapshot.config != s.description.Config {
		return nil, ErrFanoutDeliveryPlan
	}
	old, v := w.description, b.description
	count := len(snapshot.description.Members)
	if (ack.Code != FanoutRootWaitingOK && ack.Code != FanoutRootWaitingAdopted) || ack.BucketRefusalCode != 0 || ack.State != StateWaitingChildren || ack.RedisNow <= 0 || ack.RedisNow > MaxPersistentInteger || ack.WaitDeadlineAt != old.WaitDeadlineAt || ack.RedisNow >= ack.WaitDeadlineAt || old.CommittedAt <= 0 || old.MaximumWaitMillis != s.description.Config.FanoutMaxWaitMillis || old.MaximumWaitMillis <= 0 || old.CommittedAt > MaxPersistentInteger-old.MaximumWaitMillis || old.WaitDeadlineAt != old.CommittedAt+old.MaximumWaitMillis || count < 1 || count > MaxSnapshotMembers || count > int(s.description.Config.FanoutMaxMembers) || int(v.ShardTotal) != count || c.request.ShardTotal != v.ShardTotal {
		return nil, ErrFanoutDeliveryPlan
	}
	if old.Qualifier != v.Qualifier || old.Namespace != v.Namespace || old.RootScheduleShard != v.RootScheduleShard || old.FanoutBucket != v.Bucket || old.RootRunID != v.RootRunID || old.FanoutID != v.FanoutID || old.RootAttempt != v.RootAttempt || old.RootJobName != v.RootJobName || old.SnapshotID != v.SnapshotID || snapshot.description.SnapshotID != v.SnapshotID || old.PlanDigest != c.request.PlanDigest || old.CommitIntentDigest != c.intentDigest || old.ExecutorID != b.prepared.description.ExecutorID || old.AttemptToken != b.prepared.description.AttemptToken {
		return nil, ErrFanoutDeliveryPlan
	}
	size := s.description.Config.FanoutDeliveryBatchSize
	if size < 1 || size > 1024 {
		return nil, ErrFanoutDeliveryPlan
	}
	mode := s.layout.description.PubSubMode
	publish, err := mode.PublishCommand()
	if err != nil {
		return nil, ErrFanoutDeliveryPlan
	}
	k := &Keyspace{state: s.layout.keyspace}
	indices, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, ErrFanoutDeliveryPlan
	}
	targets := make([]FanoutDeliveryTarget, count)
	keys := make([]string, 2, 2+3*count)
	keys[0], keys[1] = v.Keys[0], indices.Receipts
	for index, member := range snapshot.description.Members {
		seq := int64(index)
		shard, err := k.FanoutShard(v.FanoutID, seq)
		if err != nil {
			return nil, ErrFanoutDeliveryPlan
		}
		inbox, err := k.FanoutInbox(v.FanoutID, member.NodeIdentity)
		if err != nil {
			return nil, ErrFanoutDeliveryPlan
		}
		notify, err := k.FanoutNotifyChannel(v.Bucket, member.NodeIdentity)
		if err != nil {
			return nil, ErrFanoutDeliveryPlan
		}
		run, err := ShardRunID(v.FanoutID, seq)
		if err != nil {
			return nil, ErrFanoutDeliveryPlan
		}
		execution, err := k.ExecutionKey(v.FanoutID, seq)
		if err != nil {
			return nil, ErrFanoutDeliveryPlan
		}
		targets[index] = FanoutDeliveryTarget{
			Seq:                     seq,
			AssignmentEpoch:         0,
			ShardRunID:              run,
			ExecutionKey:            execution,
			TargetNodeIdentity:      member.NodeIdentity,
			TargetStartupID:         member.StartupID,
			TargetHeartbeatRevision: member.HeartbeatRevision,
			OriginExecutorID:        old.ExecutorID,
		}
		keys = append(keys, shard, inbox, notify)
	}
	description := FanoutDeliveryPlanDescription{
		WaitingRequest:      old,
		WaitingConfirmation: ack,
		Beginning:           v,
		ShardTotal:          v.ShardTotal,
		BatchSize:           int32(size),
		BatchCount:          (v.ShardTotal-1)/int32(size) + 1,
		PubSubMode:          mode,
		PublishCommand:      publish,
		Targets:             targets,
		Keys:                keys,
	}
	intent, err := s.fanoutDeliveryPlanIntent(description, snapshot.description)
	if err != nil {
		return nil, err
	}
	description.IntentDigest = intent
	return &FanoutDeliveryPlan{state: &fanoutDeliveryPlanState{
		waiting:     w,
		config:      s.description.Config,
		description: description,
	}}, nil
}

// fanoutDeliveryPlanIntent 业务作用：以原持久等待合同和冻结快照确定唯一首投计划，原发布者和接续进程可采用同一批次。
// 参数说明：
// - description：原根等待、目标及全部路由，不包含新的后台选择。
// - snapshot：已核对的原冻结快照。
// 返回：与进程和观察时刻无关的有界计划摘要。读取到的等待时刻仍由发布入口验证。
func (s *runtimeProfileState) fanoutDeliveryPlanIntent(description FanoutDeliveryPlanDescription, snapshot ClusterSnapshotDescription) (string, error) {
	// 观察回执仅提供本次时序门禁，不能让两次有效观察为同一原等待产生两份投递责任。
	description.WaitingConfirmation = FanoutRootWaitingResultDescription{
		Code:           FanoutRootWaitingOK,
		State:          StateWaitingChildren,
		WaitDeadlineAt: description.WaitingRequest.WaitDeadlineAt,
	}
	material, err := json.Marshal(struct {
		Config   RuntimeConfig
		Snapshot ClusterSnapshotDescription
		Plan     FanoutDeliveryPlanDescription
	}{
		Config:   s.description.Config,
		Snapshot: snapshot,
		Plan:     description,
	})
	if err != nil || len(material) > MaxFanoutDeliveryPlanBytes {
		return "", ErrFanoutDeliveryPlan
	}
	digest := framedJobDigest("fanout_initial_delivery_plan", s.layout.description.Fingerprint, string(material))
	return hex.EncodeToString(digest[:]), nil
}

// Description 业务作用：交付原等待确认和首次目标坐标的独立副本，避免调用方改写未来批次或借历史快照声称当前可执行。
// 参数说明: 无。
// 返回：全部嵌套切片独立的完整描述；空句柄拒绝。首次epoch=0为原初始合同，不证明当前assignment、成员存活或持久游标仍匹配。
func (p *FanoutDeliveryPlan) Description() (FanoutDeliveryPlanDescription, error) {
	if p == nil || p.state == nil {
		return FanoutDeliveryPlanDescription{}, ErrFanoutDeliveryPlan
	}
	v := p.state.description
	v.Targets = append([]FanoutDeliveryTarget{}, v.Targets...)
	v.Keys = append([]string{}, v.Keys...)
	return v, nil
}

// String 业务作用：默认格式化保持根等待、目标与路由材料私有。
// 参数说明: 无。
// 返回：固定计划类别，不发布业务。
func (p FanoutDeliveryPlan) String() string {
	return "job.FanoutDeliveryPlan"
}

// GoString 业务作用：详细格式化不展开原身份、等待事实或目标集合。
// 参数说明: 无。
// 返回：固定计划类别。
func (p FanoutDeliveryPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式记录投递路由、原快照或控制令牌。
// 参数说明: 无。
// 返回：固定字符串属性，不授予当前投递权。
func (p FanoutDeliveryPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
