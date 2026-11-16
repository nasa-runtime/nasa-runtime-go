package job

import (
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

var ErrRunDeferRequest = errors.New("nadis/job: run deferral request rejected")

type RunDeferRequestDescription struct {
	Qualifier  string
	Namespace  string
	Shard      uint32
	JobName    string
	WorkerName string
	RunID      string
	MessageID  string
	Keys       [5]string
	Arguments  [5]string
}

type RunDeferRequest struct {
	state *runDeferRequestState
}

type runDeferRequestState struct {
	declaration *executorDeclarationState
	keyspace    *keyspaceState
	config      RuntimeConfig
	description RunDeferRequestDescription
}

// NewRunDeferRequest 业务作用：为原普通Worker的已拉取消息冻结延后意图，避免本地容量不足时丢失Run的持久可见性。
// 参数说明：
// - declaration：本profile原私有Keyspace及完整配置的普通声明，决定任务与实际Worker Stream。
// - runID：规范32字符小写hex身份，不证明当前Run仍可延后。
// - messageID：原Dispatch规范消息身份，不证明当前PEL或消息存在。
// 返回：独立5键5参数请求，延迟为MinScanIntervalMillis；非法来源、Fanout、身份或消息整体拒绝且无Redis操作。不取得执行权、不自动ACK或重发。
func (p *RuntimeProfile) NewRunDeferRequest(declaration *ExecutorDeclaration, runID, messageID string) (*RunDeferRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if declaration == nil || declaration.state == nil || declaration.state.keyspace != s.layout.keyspace || declaration.state.config != s.description.Config {
		return nil, ErrRunDeferRequest
	}
	d := declaration.state
	// 普通可见索引不能接管Fanout创建或分片投递责任，消息身份也不能靠裁剪变成另一项。
	if d.description.FanoutCapable || d.definition.description.Trigger == TriggerFanoutOnly || !canonicalRunID(runID) || !manualFireStreamID(messageID) {
		return nil, ErrRunDeferRequest
	}
	keyspace := &Keyspace{state: d.keyspace}
	definition := d.definition.description
	shard, err := keyspace.ScheduleShard(definition.Name)
	if err != nil {
		return nil, ErrRunDeferRequest
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return nil, ErrRunDeferRequest
	}
	run, err := keyspace.Run(shard, runID)
	if err != nil {
		return nil, ErrRunDeferRequest
	}
	keys, err := keyspace.Job(shard, definition.Name)
	if err != nil {
		return nil, ErrRunDeferRequest
	}
	dispatch, err := keyspace.Dispatch(shard, definition.WorkerName)
	if err != nil {
		return nil, ErrRunDeferRequest
	}
	config := s.description.Config
	return &RunDeferRequest{state: &runDeferRequestState{
		declaration: d,
		keyspace:    d.keyspace,
		config:      config,
		description: RunDeferRequestDescription{
			Qualifier:  s.layout.source.qualifier,
			Namespace:  d.keyspace.config.Namespace,
			Shard:      shard,
			JobName:    definition.Name,
			WorkerName: definition.WorkerName,
			RunID:      strings.Clone(runID),
			MessageID:  strings.Clone(messageID),
			Keys: [5]string{
				run,
				indexes.Visible,
				dispatch,
				keys.Definition,
				indexes.Completion,
			},
			Arguments: [5]string{
				strings.Clone(runID),
				strings.Clone(messageID),
				strconv.FormatInt(config.MinScanIntervalMillis, 10),
				s.layout.description.DispatchGroup,
				strconv.FormatInt(config.RunRetentionMillis, 10),
			},
		},
	}}, nil
}

// Description 业务作用：交付原冻结延后意图的独立值，供宿主核对Worker路由及消息而不改写原请求。
// 参数说明: 无。
// 返回：完整5键5参数；空句柄拒绝，数组和标量按值复制，快照不证明已ACK或仍处QUEUED。
func (r *RunDeferRequest) Description() (RunDeferRequestDescription, error) {
	if r == nil || r.state == nil {
		return RunDeferRequestDescription{}, ErrRunDeferRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不隐式暴露消息、任务或持久坐标。
// 参数说明: 无。
// 返回：固定请求类别摘要。
func (r RunDeferRequest) String() string {
	return "job.RunDeferRequest"
}

// GoString 业务作用：详细格式化仍保持延后材料私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r RunDeferRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动展开延后目标或消息材料。
// 参数说明: 无。
// 返回：固定字符串属性，不发起ACK或修改可见性。
func (r RunDeferRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
