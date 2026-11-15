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
	profile     *runtimeProfileState
	declaration *executorDeclarationState
	codec       WireCodec
	limit       int
	keys        []string
	args        []any
}

// ReadFanoutSnapshot 业务作用：在同一registry原子观察内选择完整存活、就绪及合同兼容的有界成员并冻结共同快照字节。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总期限，覆盖确认、选择、解析和终态日志真实退出。
// - declaration：原私有Keyspace和全部相同运行参数形成的Fanout声明；不要求当前进程登记该Worker，也不以声明证明远端Handler存在。
// - codec：本次任务明确使用且原声明允许的单个封闭编码。
// 返回：完整不可变快照；零成员仍可形成历史观察。超过候选预算、合同、存储、时钟或节点权威不成立整体拒绝，命令或协议未知无部分结果。不自动重发、不创建Fanout根或授予执行权，布局与参数确认沿Confirm语义。
func (p *RuntimeProfile) ReadFanoutSnapshot(ctx context.Context, declaration *ExecutorDeclaration, codec WireCodec) (snapshot *ClusterSnapshot, err error) {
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
	if commandErr != nil {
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
	name, err := codec.WireName()
	if !allowed || err != nil {
		return fanoutSnapshotPlan{}, ErrFanoutSnapshotInput
	}
	prefix, err := (&Keyspace{
		state: s.layout.keyspace,
	}).registryPrefix()
	if err != nil {
		return fanoutSnapshotPlan{}, ErrFanoutSnapshotInput
	}
	return fanoutSnapshotPlan{
		profile:     s,
		declaration: d,
		codec:       codec,
		limit:       int(s.description.Config.FanoutMaxMembers),
		keys:        []string{d.keys[0], d.keys[2], d.keys[3], d.keys[4]},
		args: []any{
			d.description.WorkerName,
			strconv.FormatInt(d.description.ContractRevision, 10),
			d.description.SchemaID,
			name,
			strconv.FormatInt(int64(s.description.Config.FanoutMaxMembers), 10),
			prefix,
		},
	}, nil
}
