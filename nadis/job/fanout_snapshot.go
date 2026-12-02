package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

var (
	ErrFanoutSnapshotInput     = errors.New("nadis/job: fanout snapshot declaration rejected")
	ErrFanoutSnapshotUnknown   = errors.New("nadis/job: fanout snapshot outcome unknown")
	ErrFanoutSnapshotContract  = errors.New("nadis/job: fanout snapshot contract rejected")
	ErrFanoutSnapshotStorage   = errors.New("nadis/job: fanout snapshot storage rejected")
	ErrFanoutSnapshotClock     = errors.New("nadis/job: fanout snapshot clock rejected")
	ErrFanoutSnapshotLimit     = errors.New("nadis/job: fanout snapshot candidate limit exceeded")
	ErrFanoutSnapshotAmbiguous = errors.New("nadis/job: fanout snapshot node authority ambiguous")
)

//go:embed lua/fanout_snapshot.lua
var fanoutSnapshotScript string

type fanoutSnapshotPlan struct {
	profile          *runtimeProfileState
	declaration      *executorDeclarationState
	contract         fanoutSnapshotContract
	workerKeyBinding string
	limit            int
	keys             []string
	args             []any
}

type fanoutSnapshotContract struct {
	worker   string
	revision int64
	schema   string
	codec    WireCodec
}

// ReadFanoutSnapshot 业务作用：在同一registry原子观察内选择完整存活、就绪及合同兼容的有界成员并冻结共同快照字节。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总期限，覆盖确认、选择、解析和终态日志真实退出。
// - declaration：原私有Keyspace和全部相同运行参数形成的Fanout声明；不要求当前进程登记该Worker，也不以声明证明远端Handler存在。
// - codec：本次任务明确使用且原声明允许的单个封闭编码。
// 返回：完整不可变快照；零成员仍可形成历史观察。超过候选预算、合同、存储、时钟或节点权威不成立整体拒绝，命令或协议未知无部分结果。不自动重发、不创建Fanout根或授予执行权，布局与参数确认沿Confirm语义。
func (p *RuntimeProfile) ReadFanoutSnapshot(ctx context.Context, declaration *ExecutorDeclaration, codec WireCodec) (*ClusterSnapshot, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := p.state
	plan, err := s.fanoutSnapshotPlan(declaration, codec)
	if err != nil {
		return nil, err
	}
	if err := p.Confirm(ctx); err != nil {
		s.observeFanoutSnapshot(err)
		return nil, err
	}
	return s.readFanoutSnapshot(ctx, plan, false)
}

// readFanoutRootSnapshot 业务作用：读取持久开放根冻结合同的当前登记候选，使跨槽协调不依赖本地 Worker。
// 参数说明：
// - ctx：协调轮次的原实际期限。
// - root：本布局当前读取的开放根。
// 返回：同源、完整的兼容观察。空集由实际登记回执确认，不建立标记或本地执行权。
func (s *runtimeProfileState) readFanoutRootSnapshot(ctx context.Context, root *FanoutRootRecord) (*ClusterSnapshot, error) {
	if root == nil || root.description == nil || root.keyspace != s.layout.keyspace ||
		(root.description.State != FanoutRootCommitted && root.description.State != FanoutRootWaitingChildren) {
		return nil, ErrFanoutSnapshotInput
	}
	plan, err := s.fanoutRegistrySnapshotPlan(rootSnapshotContract(*root.description))
	if err != nil {
		return nil, err
	}
	return s.readFanoutSnapshot(ctx, plan, true)
}

// readFanoutSnapshot 业务作用：在同一真实来源责任内交付当前完整兼容成员，历史观察须由后续写入重新确认。
// 参数说明：
// - ctx：调用者原期限，覆盖读取和解析。
// - plan：来自已绑定声明或同源开放根的登记读计划。
// - verifyMarkers：为监视读取只读复验已建立的布局与运行合同。
// 返回：包含所有合法候选和选择时刻的不可变快照，任何固定失败不产生部分成员集。
func (s *runtimeProfileState) readFanoutSnapshot(ctx context.Context, plan fanoutSnapshotPlan, verifyMarkers bool) (snapshot *ClusterSnapshot, err error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutSnapshot(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消不释放真实选择和解析工作，快照与终态日志结束之后才归还来源额度。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			snapshot, err = nil, ErrFanoutSnapshotUnknown
		}
		s.observeFanoutSnapshot(err)
	}()
	if verifyMarkers {
		// 由持久根触发的只读查找须保有共同布局，但不能代替节点初始化或重新建立运行标记。
		if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
			completed = true
			return nil, err
		}
	}
	if decision := s.snapshotBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob fanout snapshot capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_snapshot",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 确认和恢复日志可能耗尽总期限；不把过期调用提升为新的选择操作。
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, fanoutSnapshotScript, plan.keys, plan.args...).Result()
	if rejectsLuaKeyAccess(commandErr) {
		// 快照脚本只读，此处可明确报告后端策略拒绝，无需保留可能的写入结果。
		err = ErrLuaKeyPolicy
	} else if commandErr != nil {
		err = ErrFanoutSnapshotUnknown
	} else {
		snapshot, err = parseClusterSnapshot(raw, plan)
	}
	completed = true
	return snapshot, err
}

// fanoutSnapshotPlan 业务作用：在任何Redis调用前冻结私有来源、Fanout合同及明确编码，限制候选读取和结果内存。
// 参数说明：
// - declaration：原来源及相同完整配置的不可变Fanout声明。
// - codec：本次任务的显式封闭编码，必须属于原声明。
// 返回：原四键六参数和最多1024候选预算；非法来源、角色、编码或预算整体拒绝，不分批或缩小声明上限。
func (s *runtimeProfileState) fanoutSnapshotPlan(declaration *ExecutorDeclaration, codec WireCodec) (fanoutSnapshotPlan, error) {
	if declaration == nil || declaration.state == nil || declaration.state.keyspace != s.layout.keyspace || declaration.state.config != s.description.Config || !declaration.state.description.FanoutCapable || s.description.Config.FanoutMaxMembers > MaxSnapshotMembers {
		return fanoutSnapshotPlan{}, ErrFanoutSnapshotInput
	}
	d := declaration.state
	allowed := false
	for _, known := range d.definition.description.Codecs {
		if codec == known {
			allowed = true
			break
		}
	}
	if !allowed {
		return fanoutSnapshotPlan{}, ErrFanoutSnapshotInput
	}
	plan, err := s.fanoutRegistrySnapshotPlan(fanoutSnapshotContract{
		worker:   d.description.WorkerName,
		revision: d.description.ContractRevision,
		schema:   d.description.SchemaID,
		codec:    codec,
	})
	if err != nil {
		return fanoutSnapshotPlan{}, err
	}
	plan.declaration = d
	return plan, nil
}

// rootSnapshotContract 业务作用：将根冻结的 Worker 合同保留在后续登记观察与目标复验中。
// 参数说明：
// - root：已由原私有布局核对的持久根描述。
// 返回：根冻结的 Worker、合同修订、Schema 与单一编码。
func rootSnapshotContract(root FanoutRootRecordDescription) fanoutSnapshotContract {
	return fanoutSnapshotContract{
		worker:   root.WorkerName,
		revision: root.ContractRevision,
		schema:   root.SchemaID,
		codec:    root.WireCodec,
	}
}

// fanoutRegistrySnapshotPlan 业务作用：用已验证的 Worker 合同派生本来源的兼容候选读坐标和目标复验坐标。
// 参数说明：
// - contract：原声明或持久根冻结的 Worker 合同。
// 返回：固定登记键、参数和候选预算，非法合同整体拒绝。
func (s *runtimeProfileState) fanoutRegistrySnapshotPlan(contract fanoutSnapshotContract) (fanoutSnapshotPlan, error) {
	k := &Keyspace{state: s.layout.keyspace}
	limit := s.description.Config.FanoutMaxMembers
	name, codecErr := contract.codec.WireName()
	registry, registryErr := k.Registry()
	capability, capabilityErr := k.Capability(contract.worker)
	contractKey, contractErr := k.Contract(contract.worker, contract.revision)
	prefix, prefixErr := k.registryPrefix()
	if codecErr != nil || registryErr != nil || capabilityErr != nil || contractErr != nil || prefixErr != nil ||
		len(contract.schema) == 0 || len(contract.schema) > MaxSchemaIDBytes || limit <= 0 || limit > MaxSnapshotMembers {
		return fanoutSnapshotPlan{}, ErrFanoutSnapshotInput
	}
	return fanoutSnapshotPlan{
		profile:          s,
		contract:         contract,
		workerKeyBinding: capability.WorkerKeyBinding,
		limit:            int(limit),
		keys:             []string{registry.Executors, capability.Members, capability.Metadata, contractKey},
		args: []any{
			contract.worker,
			strconv.FormatInt(contract.revision, 10),
			contract.schema,
			name,
			strconv.FormatInt(int64(limit), 10),
			prefix,
		},
	}, nil
}
