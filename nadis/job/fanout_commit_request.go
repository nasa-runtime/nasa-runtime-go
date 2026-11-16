package job

import (
	"errors"
	"log/slog"
)

var ErrFanoutCommitRequest = errors.New("nadis/job: fanout commit declaration rejected")

type FanoutCommitRequestDescription struct {
	Qualifier          string
	Namespace          string
	Bucket             uint32
	FanoutID           string
	RootRunID          string
	SnapshotID         string
	ShardTotal         int32
	BatchSize          int32
	BatchCount         int32
	PayloadBytes       int64
	PreparedDeadlineAt int64
	PlanDigest         string
	Keys               [3]string
	Arguments          [1]string
}

type FanoutCommitRequest struct {
	state *fanoutCommitRequestState
}

type fanoutCommitRequestState struct {
	plan        *fanoutAddShardsRequestState
	config      RuntimeConfig
	description FanoutCommitRequestDescription
}

// NewFanoutCommitRequest 业务作用：从完整冻结分片计划保留同桶提交坐标及原创建意图，避免用单批确认或外部身份替换整批提交材料。
// 参数说明：
// - shards：本profile原私有来源与完整运行参数产生的完整分片计划，含原Begin及所有固定批次，不以单批回执代替。
// 返回：纯内存三键一参数请求并共享原不可变完整计划；空计划、外来来源或运行参数不一致拒绝。不访问Redis、不确认分片存在或计数齐全，不延长原截止，也不提交、完成普通根或投递业务。
func (p *RuntimeProfile) NewFanoutCommitRequest(shards *FanoutAddShardsRequest) (*FanoutCommitRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if shards == nil || shards.state == nil {
		return nil, ErrFanoutCommitRequest
	}
	r := shards.state
	if len(r.batches) == 0 {
		return nil, ErrFanoutCommitRequest
	}
	b := r.batches[0]
	// 原计划必须保留已确认Begin的私有链路；相同公开描述、另一来源或不同运行预算不能成为本提交请求的依据。
	if b.begun.prepared.declaration.keyspace != s.layout.keyspace || b.config != s.description.Config || b.begun.config != s.description.Config {
		return nil, ErrFanoutCommitRequest
	}
	v := r.description
	k := &Keyspace{state: b.begun.prepared.declaration.keyspace}
	keys, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, ErrFanoutCommitRequest
	}
	return &FanoutCommitRequest{state: &fanoutCommitRequestState{
		plan:   r,
		config: b.config,
		description: FanoutCommitRequestDescription{
			Qualifier:          v.Qualifier,
			Namespace:          v.Namespace,
			Bucket:             v.Bucket,
			FanoutID:           v.FanoutID,
			RootRunID:          v.RootRunID,
			SnapshotID:         v.SnapshotID,
			ShardTotal:         v.ShardTotal,
			BatchSize:          v.BatchSize,
			BatchCount:         v.BatchCount,
			PayloadBytes:       v.PayloadBytes,
			PreparedDeadlineAt: v.PreparedDeadlineAt,
			PlanDigest:         v.PlanDigest,
			Keys:               [3]string{b.begun.description.Keys[0], keys.Roots, keys.Completion},
			Arguments:          [1]string{v.FanoutID},
		},
	}}, nil
}

// Description 业务作用：显式交付整批提交的原坐标、计划摘要及创建截止，不自动展开分片参数正文。
// 参数说明: 无。
// 返回：独立标量及数组副本，修改不改变原请求或完整计划；空请求拒绝。描述只证明内存材料相互绑定，不证明持久分片齐全、提交完成或当前仍有发布窗口。
func (r *FanoutCommitRequest) Description() (FanoutCommitRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCommitRequestDescription{}, ErrFanoutCommitRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持提交身份、计划与原分片参数私有。
// 参数说明: 无。
// 返回：固定提交请求类别，不执行持久命令。
func (r FanoutCommitRequest) String() string {
	return "job.FanoutCommitRequest"
}

// GoString 业务作用：详细格式化仍不交付原提交坐标或完整分片计划。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCommitRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动展开提交参数、目标成员或原正文。
// 参数说明: 无。
// 返回：固定字符串属性，不形成任何业务执行许可。
func (r FanoutCommitRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
