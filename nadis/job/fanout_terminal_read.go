package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

var ErrFanoutTerminalCoordination = errors.New("nadis/job: fanout terminal requires its original coordination path")

var errNativeCreationCancellation = errors.New("nadis/job: native fanout cancelled before commit")

//go:embed lua/read_fanout_terminal.lua
var readFanoutTerminalScript string

type FanoutTerminalDescription struct {
	Qualifier         string
	Namespace         string
	Bucket            uint32
	FanoutID          string
	RootRunID         string
	RootAttempt       int32
	RootJobName       string
	RootScheduleShard uint32
	State             FanoutRootState
	ShardTotal        int32
	SuccessCount      int32
	FailedCount       int32
	DeadCount         int32
	SkippedCount      int32
	CancelledCount    int32
	CancelReason      string
	ErrorType         string
	FinishedAt        int64
	ExpireAt          int64
	ReconciledAt      int64
	RedisNow          int64
	// CreationTimedOut 表示桶从未提交；此时计数不包含桶内尚未运行的分片。
	CreationTimedOut bool `json:"CreationTimedOut,omitempty"`
	// CreationCancelled 表示在提交前取消；CancelledCount 包含原声明中从未建立的逻辑位置。
	CreationCancelled bool `json:"CreationCancelled,omitempty"`
}

type FanoutTerminalRecord struct {
	profile     *runtimeProfileState
	description FanoutTerminalDescription
	creation    nativeFanoutCreationProof
}

// ReadFanoutTerminal 业务作用：在同一桶内验证已结束的分片及根结果，为普通根的后续结果回填提供持久事实。
// 参数说明：
// - ctx：存活且剩余最多30秒的预算，覆盖确认、根定位、单槽观察、解释和诊断。
// - fanoutID：从原普通根和 attempt 派生的规范 Fanout 身份。
// 返回：完整分片终态或已确认的原生创建超时与提交前取消。根缺席或未终态时为空，独立创建和取消沿原控制路径处理。
func (p *RuntimeProfile) ReadFanoutTerminal(ctx context.Context, fanoutID string) (record *FanoutTerminalRecord, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, err := k.FanoutRoot(fanoutID)
	if err != nil {
		return nil, err
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.layout.observeFanoutRootRead(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			record, err = nil, ErrFanoutRootRead
		}
		if err != ErrFanoutTerminalCoordination {
			s.layout.observeFanoutRootRead(err)
		}
	}()
	record, err = s.readFanoutTerminal(ctx, k, fanoutID, rootKey)
	completed = true
	return record, err
}

// readFanoutTerminal 业务作用：用原根投影派生有界物理片地址，再在同一槽完整核对根、分片和控制索引。
// 参数说明：
// - ctx：已持有来源额度的原预算。
// - k：与运行参数同一私有布局的 Keyspace。
// - fanoutID：原规范根身份。
// - rootKey：从原 Keyspace 派生的根键。
// 返回：可供后续独立回填复验的终态快照、干净缺席或固定失败。
func (s *runtimeProfileState) readFanoutTerminal(ctx context.Context, k *Keyspace, fanoutID, rootKey string) (*FanoutTerminalRecord, error) {
	// 未确认的运行参数不能决定回填证据规模，也不能借只读路径补建持久声明。
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		if err == ErrFanoutDeliveryVerification {
			return nil, ErrFanoutRootRead
		}
		return nil, err
	}
	root, err := s.layout.readFanoutRootFields(ctx, fanoutID, rootKey)
	if err != nil || root == nil {
		return nil, err
	}
	v := root.description
	if !fanoutRootTerminalResult(v.State) {
		return nil, nil
	}
	if v.ShardTotal <= 0 {
		return nil, ErrFanoutTerminalCoordination
	}
	keys, args, err := s.fanoutTerminalPacket(k, fanoutTerminalIdentity(v))
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	raw, err := s.layout.source.client.Eval(ctx, readFanoutTerminalScript, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutRootRead
	}
	terminal, err := s.parseFanoutTerminal(raw, v)
	if err == ErrFanoutTerminalCoordination && v.State == FanoutRootFailed || err == errNativeCreationCancellation {
		return s.readNativeFanoutCreationTerminal(ctx, k, v)
	}
	return terminal, err
}

// fanoutTerminalPacket 业务作用：为终态观察与对账复验派生同一桶的全部原序地址和稳定控制参数。
// 参数说明：
// - k：同原私有来源与运行声明的 Keyspace。
// - v：已经验证原来源与根定位的终态控制材料。
// 返回：键、参数及派生错误，成员数量和访问地址受原配置约束，不读取 Redis。
func (s *runtimeProfileState) fanoutTerminalPacket(k *Keyspace, v FanoutTerminalDescription) ([]string, []any, error) {
	total := int(v.ShardTotal)
	if total <= 0 || total > MaxSnapshotMembers || total > int(s.description.Config.FanoutMaxMembers) {
		return nil, nil, ErrFanoutRootRecord
	}
	rootKey, err := k.FanoutRoot(v.FanoutID)
	if err != nil {
		return nil, nil, ErrFanoutRootSource
	}
	indexes, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, nil, ErrFanoutRootSource
	}
	stateName, err := v.State.WireName()
	if err != nil {
		return nil, nil, ErrFanoutRootRecord
	}
	keys := make([]string, 5, 5+total)
	keys[0], keys[1], keys[2], keys[3], keys[4] = rootKey, indexes.GC, indexes.Receipts, indexes.Ready, indexes.Leases
	args := make([]any, 0, 10+total)
	args = append(args, v.FanoutID, v.Qualifier, v.RootRunID, strconv.FormatInt(int64(v.RootAttempt), 10), v.RootJobName,
		strconv.FormatUint(uint64(v.RootScheduleShard), 10), stateName, strconv.Itoa(total), strconv.FormatInt(v.ExpireAt, 10), v.CancelReason)
	for seq := range total {
		key, err := k.FanoutShard(v.FanoutID, int64(seq))
		if err != nil {
			return nil, nil, ErrFanoutRootSource
		}
		identity, err := k.ExecutionKey(v.FanoutID, int64(seq))
		if err != nil {
			return nil, nil, ErrFanoutRootSource
		}
		keys = append(keys, key)
		args = append(args, identity)
	}
	return keys, args, nil
}

// fanoutTerminalIdentity 业务作用：复用已完整核对来源的原根定位，后续终态生产再补入实际观察事实。
// 参数说明：
// - v：原私有布局产生的已验证根投影。
// 返回：根控制字段副本。不建立终态授权，未读取的结果和时刻留空。
func fanoutTerminalIdentity(v *FanoutRootRecordDescription) FanoutTerminalDescription {
	return FanoutTerminalDescription{
		Qualifier:         v.Qualifier,
		Namespace:         v.Namespace,
		Bucket:            v.Bucket,
		FanoutID:          v.FanoutID,
		RootRunID:         v.RootRunID,
		RootAttempt:       v.RootAttempt,
		RootJobName:       v.RootJobName,
		RootScheduleShard: v.RootScheduleShard,
		State:             v.State,
		ShardTotal:        v.ShardTotal,
		CancelReason:      v.CancelReason,
		ExpireAt:          v.ExpireAt,
	}
}

// sameFanoutTerminal 业务作用：判断两次观察能否沿同一稳定业务终态交接，将读时钟和后续对账进度留给各阶段独立验证。
// 参数说明：
// - original：调用方冻结的桶内终态。
// - current：当前位置近期的完整终态观察。
// 返回：原根、计数、结果和截止均一致时为 true，不因后续对账时间改变原结果。
func sameFanoutTerminal(original, current FanoutTerminalDescription) bool {
	original.RedisNow, original.ReconciledAt = current.RedisNow, current.ReconciledAt
	return original == current
}

// fanoutRootTerminalResult 业务作用：选择可以映射到普通根业务结果的桶内状态。
// 参数说明：
// - state：已核对线协议的 Fanout 根状态。
// 返回：成功、部分失败、失败或取消时为 true。建立、等待和清理阶段不产生新的普通根结果。
func fanoutRootTerminalResult(state FanoutRootState) bool {
	return state == FanoutRootSucceeded || state == FanoutRootPartialFailed || state == FanoutRootFailed || state == FanoutRootCancelled
}

// Description 业务作用：显式交付原桶终态、原因和普通根定位，供宿主观察或进入独立回填流程。
// 参数说明: 无。
// 返回：完整值副本。空句柄返回根记录错误，读取描述不取得写权限。
func (r *FanoutTerminalRecord) Description() (FanoutTerminalDescription, error) {
	if r == nil || r.profile == nil {
		return FanoutTerminalDescription{}, ErrFanoutRootRecord
	}
	return r.description, nil
}

// String 业务作用：默认格式化只显示终态快照类别，防止泄漏具体根与业务原因。
// 参数说明: 无。
// 返回：固定类别字符串，不访问 Redis 或改变观察结果。
func (r FanoutTerminalRecord) String() string {
	return "job.FanoutTerminalRecord"
}

// GoString 业务作用：详细格式化同样隐藏持久根及分片结果坐标。
// 参数说明: 无。
// 返回：固定类别字符串。
func (r FanoutTerminalRecord) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志仅记录终态证据类别，防止隐式输出身份与取消原因。
// 参数说明: 无。
// 返回：固定字符串属性，不作当前状态判断。
func (r FanoutTerminalRecord) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
