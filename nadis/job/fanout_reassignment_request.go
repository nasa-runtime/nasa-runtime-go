package job

import (
	"errors"
	"log/slog"
	"strconv"
)

var (
	ErrFanoutReassignmentInput    = errors.New("nadis/job: fanout reassignment request rejected")
	ErrFanoutReassignmentNoTarget = errors.New("nadis/job: fanout reassignment has no newly eligible target")
)

type FanoutReassignmentRequestDescription struct {
	FanoutID            string
	Bucket              uint32
	Seq                 int64
	WorkerName          string
	Observed            FanoutCapabilityMember
	Target              ExecutorMember
	SelectedAt          int64
	NextAssignmentEpoch int64
	NextAssignmentCount int32
	Keys                [5]string
	Arguments           [11]string
}

type FanoutReassignmentRequest struct {
	profile          *runtimeProfileState
	root             FanoutRootRecordDescription
	declaration      *executorDeclarationState
	bucketObservedAt int64
	description      FanoutReassignmentRequestDescription
}

// NewFanoutReassignmentRequest 业务作用：从原等待能力分片及相容执行器快照冻结一次失败改派，保持原执行身份和分配限制。
// 参数说明：
// - batch：同一运行实例读取的原能力轮询，须含原等待分片。
// - seq：本轮中的稳定物理序号。
// - compatible：同一私有布局、完整运行配置和原 Worker 合同的实际兼容快照。
// 返回：原五键十一参数与冻结候选。无新的存活证据或没有剩余换节点配额时可拒绝；无 Redis I/O，不创建下一代次或授予执行权。
func (p *RuntimeProfile) NewFanoutReassignmentRequest(batch *FanoutCapabilityBatch, seq int64, compatible *ClusterSnapshot) (*FanoutReassignmentRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if batch == nil || batch.profile != s || compatible == nil || compatible.state == nil ||
		batch.root.FailurePolicy != FanoutReassignOnFailure || batch.description.RedisNow <= 0 {
		return nil, ErrFanoutReassignmentInput
	}
	snapshot := compatible.state
	if snapshot.keyspace != s.layout.keyspace || snapshot.config != s.description.Config || snapshot.declaration == nil ||
		snapshot.description.SelectedAt <= 0 || snapshot.codec != batch.root.WireCodec {
		return nil, ErrFanoutReassignmentInput
	}
	d := snapshot.declaration.description
	if !d.FanoutCapable || d.WorkerName != batch.root.WorkerName || d.ContractRevision != batch.root.ContractRevision || d.SchemaID != batch.root.SchemaID {
		return nil, ErrFanoutReassignmentInput
	}
	var current FanoutCapabilityMember
	for _, candidate := range batch.description.Members {
		if candidate.Seq == seq {
			current = candidate
			break
		}
	}
	if current.AssignmentCount <= 0 || current.AssignmentEpoch >= MaxPersistentInteger {
		return nil, ErrFanoutReassignmentInput
	}
	target, nextCount, ok := chooseFanoutReassignmentTarget(current, snapshot.description.Members, s.description.Config.FanoutMaxAssignments)
	if !ok {
		return nil, ErrFanoutReassignmentNoTarget
	}
	return s.freezeFanoutReassignment(batch, snapshot, current, target, nextCount)
}

// chooseFanoutReassignmentTarget 业务作用：优先选择不同的兼容节点；没有可换节点时，原节点只凭新存活事实接续。
// 参数说明：
// - current：原等待分片的目标、启动身份、心跳观察及换节点计数。
// - members：经过原子选择、按稳定节点排序的兼容成员。
// - limit：运行配置规定的换节点配额。
// 返回：选中的稳定目标及新计数。原节点无前进证据或没有合法目标时返回 false。
func chooseFanoutReassignmentTarget(current FanoutCapabilityMember, members []ExecutorMember, limit int32) (ExecutorMember, int32, bool) {
	var revived ExecutorMember
	for _, member := range members {
		if member.NodeIdentity != current.TargetNodeIdentity {
			if current.AssignmentCount < limit {
				return member, current.AssignmentCount + 1, true
			}
		} else if member.StartupID != current.TargetStartupID || member.HeartbeatRevision > current.TargetHeartbeatRevision {
			// 相同启动且心跳未前进时，继续写相同节点会反复改变代次而没有新的可用证据。
			revived = member
		}
	}
	return revived, current.AssignmentCount, revived.NodeIdentity != ""
}

// freezeFanoutReassignment 业务作用：派生同桶旧收件坐标和稳定分片协议参数，避免宿主替换目标、模式或地址。
// 参数说明：
// - batch：确认原根、Worker 合同及等待分片的桶内观察。
// - snapshot：真实选取该成员的兼容性观察。
// - current：原未持权的能力等待分片。
// - target：从原兼容快照选出的确定目标。
// - nextCount：按换节点限制计算的新计数。
// 返回：完整冻结请求或定位错误，不改旧消息、索引、assignment 或兼容成员登记。
func (s *runtimeProfileState) freezeFanoutReassignment(batch *FanoutCapabilityBatch, snapshot *clusterSnapshotState, current FanoutCapabilityMember, target ExecutorMember, nextCount int32) (*FanoutReassignmentRequest, error) {
	root := batch.root
	k := &Keyspace{state: s.layout.keyspace}
	indexes, err := k.Fanout(root.Bucket)
	if err != nil {
		return nil, ErrFanoutReassignmentInput
	}
	shard, err := k.FanoutShard(root.FanoutID, current.Seq)
	if err != nil {
		return nil, ErrFanoutReassignmentInput
	}
	inbox, err := k.FanoutInbox(root.FanoutID, current.TargetNodeIdentity)
	if err != nil {
		return nil, ErrFanoutReassignmentInput
	}
	return &FanoutReassignmentRequest{
		profile:          s,
		root:             root,
		declaration:      snapshot.declaration,
		bucketObservedAt: batch.description.RedisNow,
		description: FanoutReassignmentRequestDescription{
			FanoutID:            root.FanoutID,
			Bucket:              root.Bucket,
			Seq:                 current.Seq,
			WorkerName:          root.WorkerName,
			Observed:            current,
			Target:              target,
			SelectedAt:          snapshot.description.SelectedAt,
			NextAssignmentEpoch: current.AssignmentEpoch + 1,
			NextAssignmentCount: nextCount,
			Keys: [5]string{
				shard,
				indexes.Receipts,
				indexes.Ready,
				indexes.Leases,
				inbox,
			},
			Arguments: [11]string{
				root.FanoutID,
				strconv.FormatInt(current.Seq, 10),
				current.TargetNodeIdentity,
				strconv.FormatInt(current.AssignmentEpoch, 10),
				target.NodeIdentity,
				target.StartupID,
				strconv.FormatInt(target.HeartbeatRevision, 10),
				fanoutInboxGroup,
				strconv.FormatInt(int64(s.description.Config.FanoutMaxAssignments), 10),
				"FAILURE",
				strconv.FormatInt(s.description.Config.FanoutCapacityWaitMillis, 10),
			},
		},
	}, nil
}

// Description 业务作用：交付有界改派意图与旧、新定位副本，用于检查下一代次和原索引范围。
// 参数说明: 无。
// 返回：已冻结的完整结构，非法句柄拒绝。描述不证明候选仍可用或分片已改派。
func (r *FanoutReassignmentRequest) Description() (FanoutReassignmentRequestDescription, error) {
	if r == nil || r.profile == nil || r.declaration == nil || r.root.FanoutID != r.description.FanoutID {
		return FanoutReassignmentRequestDescription{}, ErrFanoutReassignmentInput
	}
	return r.description, nil
}

// String 业务作用：默认格式化时隐藏旧节点、新节点和持久键。
// 参数说明: 无。
// 返回：固定类型名称。
func (r FanoutReassignmentRequest) String() string {
	return "job.FanoutReassignmentRequest"
}

// GoString 业务作用：详细格式化仍不公开原重分配坐标。
// 参数说明: 无。
// 返回：固定类型名称。
func (r FanoutReassignmentRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志避免隐式公开节点及 assignment 证据。
// 参数说明: 无。
// 返回：固定日志属性。
func (r FanoutReassignmentRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
