package job

import (
	"encoding/base64"
	"errors"
	"log/slog"
	"strconv"
)

var ErrFanoutBeginRequest = errors.New("nadis/job: fanout begin declaration rejected")

type FanoutBeginRequestDescription struct {
	Qualifier            string
	Namespace            string
	Bucket               uint32
	RootScheduleShard    uint32
	FanoutID             string
	RootRunID            string
	RootAttempt          int32
	RootJobName          string
	SnapshotID           string
	WorkerName           string
	ContractRevision     int64
	SchemaID             string
	WireCodec            WireCodec
	ShardTotal           int32
	ReceiptTimeoutMillis int64
	ReceiptMaxRetries    int32
	FailurePolicy        FanoutFailurePolicy
	CreateTimeoutMillis  int64
	PreparedDeadlineAt   int64
	Keys                 [2]string
	Arguments            [17]string
}

type FanoutBeginRequest struct {
	state *fanoutBeginRequestState
}

type fanoutBeginRequestState struct {
	prepared    *fanoutRootPrepareRequestState
	config      RuntimeConfig
	description FanoutBeginRequestDescription
}

// NewFanoutBeginRequest 业务作用：从已确认的原普通根准备意图冻结Fanout桶创建材料，避免跨槽时替换目标快照或借用其它来源的确认。
// 参数说明：
// - prepared：本profile原私有来源及完整运行参数的PREPARED或ADOPTED完整回执，只有真实准备入口可附带原冻结请求。
// - failurePolicy：本批次明确选择的分片失败策略，与目标合同一起冻结，不从根定义的同名缺省推断。
// 返回：纯内存两键十七参数请求，快照采用原JSON字节的标准Base64；非法来源、回执、策略或精确数值整体拒绝。构造不访问Redis、不延长原准备截止，也不证明批次已建立或目标仍存活。
func (p *RuntimeProfile) NewFanoutBeginRequest(prepared *FanoutRootPrepareResult, failurePolicy FanoutFailurePolicy) (*FanoutBeginRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if prepared == nil || prepared.description == nil || prepared.prepared == nil {
		return nil, ErrFanoutBeginRequest
	}
	r := prepared.prepared
	ack := *prepared.description
	// 回执必须保留原私有请求绑定，公开标量相同或另一profile的已知成功不能成为本桶创建依据。
	if r.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config || r.snapshot.keyspace != s.layout.keyspace || r.snapshot.config != s.description.Config || (ack.Code != FanoutRootPreparePrepared && ack.Code != FanoutRootPrepareAdopted) || ack.CreateDeadlineAt <= 0 || ack.CreateDeadlineAt > MaxPersistentInteger {
		return nil, ErrFanoutBeginRequest
	}
	policy, err := failurePolicy.WireName()
	if err != nil {
		return nil, ErrFanoutBeginRequest
	}
	root := r.declaration.definition.description
	if root.FanoutReceiptTimeoutMillis <= 0 || root.FanoutReceiptTimeoutMillis > MaxPersistentInteger || root.FanoutReceiptMaxRetries < 0 {
		return nil, ErrFanoutBeginRequest
	}
	v := r.description
	k := &Keyspace{state: r.declaration.keyspace}
	bucket, err := k.FanoutBucket(v.FanoutID)
	if err != nil {
		return nil, ErrFanoutBeginRequest
	}
	keys, err := k.Fanout(bucket)
	if err != nil {
		return nil, ErrFanoutBeginRequest
	}
	rootKey, err := k.FanoutRoot(v.FanoutID)
	if err != nil {
		return nil, ErrFanoutBeginRequest
	}
	codec, err := v.WireCodec.WireName()
	if err != nil {
		return nil, ErrFanoutBeginRequest
	}
	view := FanoutBeginRequestDescription{
		Qualifier:            v.Qualifier,
		Namespace:            v.Namespace,
		Bucket:               bucket,
		RootScheduleShard:    v.Shard,
		FanoutID:             v.FanoutID,
		RootRunID:            v.RunID,
		RootAttempt:          v.RootAttempt,
		RootJobName:          v.JobName,
		SnapshotID:           v.SnapshotID,
		WorkerName:           v.TargetWorkerName,
		ContractRevision:     v.TargetContractRevision,
		SchemaID:             v.TargetSchemaID,
		WireCodec:            v.WireCodec,
		ShardTotal:           v.ShardTotal,
		ReceiptTimeoutMillis: root.FanoutReceiptTimeoutMillis,
		ReceiptMaxRetries:    root.FanoutReceiptMaxRetries,
		FailurePolicy:        failurePolicy,
		CreateTimeoutMillis:  v.CreateTimeoutMillis,
		PreparedDeadlineAt:   ack.CreateDeadlineAt,
		Keys:                 [2]string{rootKey, keys.Roots},
		Arguments: [17]string{
			v.FanoutID,
			v.RunID,
			strconv.FormatInt(int64(v.RootAttempt), 10),
			v.SnapshotID,
			base64.StdEncoding.EncodeToString(r.snapshot.wireJSON),
			v.TargetWorkerName,
			strconv.FormatInt(v.TargetContractRevision, 10),
			v.TargetSchemaID,
			codec,
			strconv.FormatInt(int64(v.ShardTotal), 10),
			strconv.FormatInt(root.FanoutReceiptTimeoutMillis, 10),
			strconv.FormatInt(int64(root.FanoutReceiptMaxRetries), 10),
			policy,
			strconv.FormatInt(v.CreateTimeoutMillis, 10),
			v.JobName,
			strconv.FormatUint(uint64(v.Shard), 10),
			v.Qualifier,
		},
	}
	return &FanoutBeginRequest{state: &fanoutBeginRequestState{
		prepared:    r,
		config:      r.config,
		description: view,
	}}, nil
}

// Description 业务作用：显式交付冻结桶坐标、根关联、目标合同及共同创建参数，供宿主核对跨槽意图。
// 参数说明: 无。
// 返回：独立标量与数组副本，修改不改变原请求或准备回执；空请求拒绝。PreparedDeadlineAt保留原普通根截止，不因内存构造取得新的创建预算。
func (r *FanoutBeginRequest) Description() (FanoutBeginRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutBeginRequestDescription{}, ErrFanoutBeginRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不展开原快照、根身份或目标合同。
// 参数说明: 无。
// 返回：固定创建请求类别，不访问Redis或建立批次。
func (r FanoutBeginRequest) String() string {
	return "job.FanoutBeginRequest"
}

// GoString 业务作用：详细格式化仍保持跨槽创建材料私有。
// 参数说明: 无。
// 返回：固定类别摘要，具体材料须显式读取。
func (r FanoutBeginRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式交付原快照、根坐标、合同或创建截止。
// 参数说明: 无。
// 返回：固定字符串属性，不形成任何持久或本地执行授权。
func (r FanoutBeginRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
