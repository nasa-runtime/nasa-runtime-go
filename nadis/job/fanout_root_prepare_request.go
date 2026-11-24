package job

import (
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

var ErrFanoutRootPrepareRequest = errors.New("nadis/job: fanout root preparation declaration rejected")

type FanoutRootPrepareRequestDescription struct {
	Qualifier              string
	Namespace              string
	Shard                  uint32
	JobName                string
	WorkerName             string
	RunID                  string
	ExecutorID             string
	RootAttempt            int32
	AttemptToken           int64
	FanoutID               string
	SnapshotID             string
	TargetWorkerName       string
	TargetContractRevision int64
	TargetSchemaID         string
	WireCodec              WireCodec
	ShardTotal             int32
	CreateTimeoutMillis    int64
	Keys                   [4]string
	Arguments              [7]string
}

type FanoutRootPrepareRequest struct {
	state *fanoutRootPrepareRequestState
}

type fanoutRootPrepareRequestState struct {
	declaration *executorDeclarationState
	snapshot    *clusterSnapshotState
	config      RuntimeConfig
	description FanoutRootPrepareRequestDescription
}

// NewFanoutRootPrepareRequest 业务作用：冻结普通根attempt与原非空Fanout能力快照的唯一准备意图，避免等待期间改换批次、目标合同或分片数量。
// 参数说明：
// - declaration：本profile原Keyspace及完整RuntimeConfig形成的普通根声明，不接受Fanout执行角色。
// - runID：32字符小写hex普通根身份，不证明该Run存在或仍由本进程持有。
// - rootAttempt：共同批次标识使用的正32位根attempt，不接受截断后可能重用批次的数值。
// - attemptToken：该根attempt的正精确持久token，不提供存活、owner或fencing已经成立的证明。
// - snapshot：同原Keyspace及完整RuntimeConfig下选择的非空原FanoutOnly快照，保留其目标合同、编码、成员顺序和历史身份。
// 返回：纯内存不可变四键七参数基础准备材料；来源、角色、快照预算或身份不成立整体拒绝。不访问Redis、不建立Fanout根、不转移普通完成权威或关闭客户端，实际提交仍需持久复验。
func (p *RuntimeProfile) NewFanoutRootPrepareRequest(declaration *ExecutorDeclaration, runID string, rootAttempt, attemptToken int64, snapshot *ClusterSnapshot) (*FanoutRootPrepareRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 普通根与目标快照必须属于同一原布局及全部参数，持久指纹相同不能替代私有来源和本地预算。
	if declaration == nil || declaration.state == nil || declaration.state.keyspace != s.layout.keyspace || declaration.state.config != s.description.Config || snapshot == nil || snapshot.state == nil {
		return nil, ErrFanoutRootPrepareRequest
	}
	d, target := declaration.state, snapshot.state
	if d.description.FanoutCapable || d.definition.description.Trigger == TriggerFanoutOnly || target.keyspace != s.layout.keyspace || target.config != s.description.Config || target.declaration == nil || target.declaration.keyspace != s.layout.keyspace || target.declaration.config != s.description.Config || !target.declaration.description.FanoutCapable || target.declaration.definition.description.Trigger != TriggerFanoutOnly {
		return nil, ErrFanoutRootPrepareRequest
	}
	count := len(target.description.Members)
	// 空能力观察不能创建有目标的根intent，超预算快照也不能通过截短成员改变既有快照身份。
	if count == 0 || count > MaxSnapshotMembers || count > int(s.description.Config.FanoutMaxMembers) || !canonicalRunID(runID) || attemptToken <= 0 || attemptToken > MaxPersistentInteger {
		return nil, ErrFanoutRootPrepareRequest
	}
	fanoutID, err := FanoutID(runID, rootAttempt)
	if err != nil {
		return nil, ErrFanoutRootPrepareRequest
	}
	k := &Keyspace{state: d.keyspace}
	definition := d.definition.description
	shard, err := k.ScheduleShard(definition.Name)
	if err != nil {
		return nil, ErrFanoutRootPrepareRequest
	}
	indexes, err := k.Shard(shard)
	if err != nil {
		return nil, ErrFanoutRootPrepareRequest
	}
	run, err := k.Run(shard, runID)
	if err != nil {
		return nil, ErrFanoutRootPrepareRequest
	}
	jobKeys, err := k.Job(shard, definition.Name)
	if err != nil {
		return nil, ErrFanoutRootPrepareRequest
	}
	view := FanoutRootPrepareRequestDescription{
		Qualifier:              d.keyspace.config.Qualifier,
		Namespace:              d.keyspace.config.Namespace,
		Shard:                  shard,
		JobName:                definition.Name,
		WorkerName:             definition.WorkerName,
		RunID:                  strings.Clone(runID),
		ExecutorID:             d.identity.description.ExecutorID,
		RootAttempt:            int32(rootAttempt),
		AttemptToken:           attemptToken,
		FanoutID:               fanoutID,
		SnapshotID:             target.description.SnapshotID,
		TargetWorkerName:       target.declaration.description.WorkerName,
		TargetContractRevision: target.declaration.description.ContractRevision,
		TargetSchemaID:         target.declaration.description.SchemaID,
		WireCodec:              target.contract.codec,
		ShardTotal:             int32(count),
		CreateTimeoutMillis:    s.description.Config.FanoutCreateTimeoutMillis,
		Keys: [4]string{
			run,
			indexes.Leases,
			indexes.Waiting,
			jobKeys.Definition,
		},
		Arguments: [7]string{
			strings.Clone(runID),
			d.identity.description.ExecutorID,
			strconv.FormatInt(attemptToken, 10),
			fanoutID,
			target.description.SnapshotID,
			strconv.Itoa(count),
			strconv.FormatInt(s.description.Config.FanoutCreateTimeoutMillis, 10),
		},
	}
	return &FanoutRootPrepareRequest{state: &fanoutRootPrepareRequestState{
		declaration: d,
		snapshot:    target,
		config:      s.description.Config,
		description: view,
	}}, nil
}

// Description 业务作用：显式交付冻结普通根与目标合同及基础准备材料的独立副本，供宿主核对固定跨槽关联意图。
// 参数说明: 无。
// 返回：原普通分片四键、共同七参数及明确目标信息；数组按值复制。空请求拒绝，修改副本不改变原快照、提交状态或本地完成权威。
func (r *FanoutRootPrepareRequest) Description() (FanoutRootPrepareRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutRootPrepareRequestDescription{}, ErrFanoutRootPrepareRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不展开根身份、目标合同、token或跨槽关联材料。
// 参数说明: 无。
// 返回：固定准备请求类别，不访问Redis或转移执行权。
func (r FanoutRootPrepareRequest) String() string {
	return "job.FanoutRootPrepareRequest"
}

// GoString 业务作用：详细格式化仍保持普通根准备及目标快照私有。
// 参数说明: 无。
// 返回：固定类别摘要，材料须显式调用Description。
func (r FanoutRootPrepareRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动交付根、执行器、token或目标快照材料。
// 参数说明: 无。
// 返回：固定字符串属性，不构造远端intent或提供任何完成授权。
func (r FanoutRootPrepareRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
