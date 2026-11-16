package job

import (
	"errors"
	"log/slog"
	"strconv"
)

var ErrFanoutRootWaitingRequest = errors.New("nadis/job: fanout ordinary root waiting declaration rejected")

type FanoutRootWaitingRequestDescription struct {
	Qualifier          string
	Namespace          string
	RootScheduleShard  uint32
	FanoutBucket       uint32
	RootRunID          string
	FanoutID           string
	RootAttempt        int32
	RootJobName        string
	ExecutorID         string
	AttemptToken       int64
	SnapshotID         string
	PlanDigest         string
	CommitIntentDigest string
	CommittedAt        int64
	CompletionID       string
	PreparedDeadlineAt int64
	MaximumWaitMillis  int64
	WaitDeadlineAt     int64
	Keys               [6]string
	Arguments          [11]string
}

type FanoutRootWaitingRequest struct {
	state *fanoutRootWaitingRequestState
}

type fanoutRootWaitingRequestState struct {
	committed   *fanoutCommitConfirmation
	description FanoutRootWaitingRequestDescription
}

// NewFanoutRootWaitingRequest 业务作用：从整批已确认提交冻结普通根等待转换材料，以原提交时刻固定最大责任窗口。
// 参数说明：
// - committed：本profile同私有来源与完整运行参数的真实OK或ADOPTED提交回执，必须保留原普通根和完整提交意图的私有关联。
// 返回：纯内存六键十一参数请求及固定等待截止；空回执、外来来源、配置不一致或精确整数加法溢出整体拒绝。不读Redis、不核对当前桶、不转换普通根、不释放串行槽、不发布终态或投递。
func (p *RuntimeProfile) NewFanoutRootWaitingRequest(committed *FanoutCommitResult) (*FanoutRootWaitingRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if committed == nil || committed.description == nil || committed.committed == nil || (committed.description.Code != FanoutCommitOK && committed.description.Code != FanoutCommitAdopted) {
		return nil, ErrFanoutRootWaitingRequest
	}
	r := committed.committed
	b := r.begun
	if b.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config || b.config != s.description.Config || b.prepared.config != s.description.Config {
		return nil, ErrFanoutRootWaitingRequest
	}
	ack := *committed.description
	maximum := r.config.FanoutMaxWaitMillis
	// 等待以桶原提交时刻为固定起点，跨槽排队或重复构造不能增加责任期限；超出共同整数范围也不能截断为较早截止。
	if ack.CommittedAt <= 0 || ack.CommittedAt > MaxPersistentInteger || maximum <= 0 || maximum > MaxPersistentInteger-ack.CommittedAt {
		return nil, ErrFanoutRootWaitingRequest
	}
	v := b.description
	k := &Keyspace{state: b.prepared.declaration.keyspace}
	indexes, err := k.Shard(v.RootScheduleShard)
	if err != nil {
		return nil, ErrFanoutRootWaitingRequest
	}
	job, err := k.Job(v.RootScheduleShard, v.RootJobName)
	if err != nil {
		return nil, ErrFanoutRootWaitingRequest
	}
	root, err := k.Run(v.RootScheduleShard, v.RootRunID)
	if err != nil {
		return nil, ErrFanoutRootWaitingRequest
	}
	return &FanoutRootWaitingRequest{state: &fanoutRootWaitingRequestState{
		committed: r,
		description: FanoutRootWaitingRequestDescription{
			Qualifier:          v.Qualifier,
			Namespace:          v.Namespace,
			RootScheduleShard:  v.RootScheduleShard,
			FanoutBucket:       v.Bucket,
			RootRunID:          v.RootRunID,
			FanoutID:           v.FanoutID,
			RootAttempt:        v.RootAttempt,
			RootJobName:        v.RootJobName,
			ExecutorID:         b.prepared.description.ExecutorID,
			AttemptToken:       b.prepared.description.AttemptToken,
			SnapshotID:         v.SnapshotID,
			PlanDigest:         r.request.PlanDigest,
			CommitIntentDigest: r.intentDigest,
			CommittedAt:        ack.CommittedAt,
			CompletionID:       ack.CompletionID,
			PreparedDeadlineAt: v.PreparedDeadlineAt,
			MaximumWaitMillis:  maximum,
			WaitDeadlineAt:     ack.CommittedAt + maximum,
			Keys: [6]string{
				root,
				indexes.Waiting,
				indexes.Running,
				indexes.Visible,
				job.WaitQueue,
				indexes.Completion,
			},
			Arguments: [11]string{
				v.RootRunID,
				v.FanoutID,
				strconv.FormatInt(int64(v.RootAttempt), 10),
				"COMMITTED",
				"",
				strconv.FormatInt(maximum, 10),
				"",
				v.RootJobName,
				strconv.FormatInt(r.config.RunRetentionMillis, 10),
				strconv.FormatInt(r.config.VisibilityTimeoutMillis, 10),
				indexes.Prefix,
			},
		},
	}}, nil
}

// Description 业务作用：显式交付普通根等待转换的原坐标、提交关联和固定最大截止，不重新计时或展开原分片正文。
// 参数说明: 无。
// 返回：独立标量及数组副本，修改不改变原请求或提交确认；空句柄拒绝。描述不证明当前根、桶、删除取消或保留期限仍允许转换。
func (r *FanoutRootWaitingRequest) Description() (FanoutRootWaitingRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutRootWaitingRequestDescription{}, ErrFanoutRootWaitingRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持普通根身份、控制令牌和提交证据私有。
// 参数说明: 无。
// 返回：固定等待请求类别，不执行持久转换。
func (r FanoutRootWaitingRequest) String() string {
	return "job.FanoutRootWaitingRequest"
}

// GoString 业务作用：详细格式化仍不展开原根或等待证据。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutRootWaitingRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录根控制令牌、提交时刻或事件身份。
// 参数说明: 无。
// 返回：固定字符串属性，不提供投递或执行许可。
func (r FanoutRootWaitingRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
