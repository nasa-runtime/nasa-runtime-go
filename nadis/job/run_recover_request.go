package job

import (
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

var ErrRunRecoverRequest = errors.New("nadis/job: run recovery request rejected")

type RunRecoverRequestDescription struct {
	Qualifier        string
	Namespace        string
	Shard            uint32
	JobName          string
	WorkerName       string
	RunID            string
	RetryDelayMillis int64
	Keys             [9]string
	Arguments        [10]string
}

type RunRecoverRequest struct {
	state *runRecoverRequestState
}

type runRecoverRequestState struct {
	declaration *executorDeclarationState
	config      RuntimeConfig
	description RunRecoverRequestDescription
}

// NewRunRecoverRequest 业务作用：从原普通任务声明冻结单次过期恢复的共同命令材料，避免等待期间重试策略或来源被重新解释。
// 参数说明：
// - declaration：本profile原私有Keyspace及完整运行配置的普通任务声明，不接受Fanout角色或描述重建。
// - runID：32字符小写hex运行身份；无需旧owner或attemptToken，也不证明租约确已过期。
// 返回：独立9键10参数恢复意图；非法来源、角色或身份整体拒绝，无Redis调用。不撤销owner、不恢复Run、不启动Handler或建立本地执行权。
func (p *RuntimeProfile) NewRunRecoverRequest(declaration *ExecutorDeclaration, runID string) (*RunRecoverRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 来源指纹相同仍不足以证明本地声明归属，必须复验原私有来源及完整运行预算。
	if declaration == nil || declaration.state == nil || declaration.state.keyspace != s.layout.keyspace || declaration.state.config != s.description.Config {
		return nil, ErrRunRecoverRequest
	}
	d := declaration.state
	// 普通恢复与Fanout聚合的索引和权威不同，不能用普通请求触发分片重分配或根收敛。
	if d.description.FanoutCapable || d.definition.description.Trigger == TriggerFanoutOnly || !canonicalRunID(runID) {
		return nil, ErrRunRecoverRequest
	}
	keyspace := &Keyspace{state: d.keyspace}
	definition := d.definition.description
	shard, err := keyspace.ScheduleShard(definition.Name)
	if err != nil {
		return nil, ErrRunRecoverRequest
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return nil, ErrRunRecoverRequest
	}
	run, err := keyspace.Run(shard, runID)
	if err != nil {
		return nil, ErrRunRecoverRequest
	}
	jobKeys, err := keyspace.Job(shard, definition.Name)
	if err != nil {
		return nil, ErrRunRecoverRequest
	}
	config := s.description.Config
	retryDelay := ordinaryRunRetryDelay(definition.RetryDelayMillis, config.MaxRunDurationMillis, runID)
	view := RunRecoverRequestDescription{
		Qualifier:        d.keyspace.config.Qualifier,
		Namespace:        d.keyspace.config.Namespace,
		Shard:            shard,
		JobName:          definition.Name,
		WorkerName:       definition.WorkerName,
		RunID:            strings.Clone(runID),
		RetryDelayMillis: retryDelay,
		Keys: [9]string{
			run,
			indexes.Leases,
			indexes.Visible,
			indexes.Running,
			jobKeys.WaitQueue,
			indexes.Waiting,
			indexes.Completion,
			jobKeys.Definition,
			indexes.Schedule,
		},
		Arguments: [10]string{
			strings.Clone(runID),
			definition.Name,
			strconv.FormatInt(int64(definition.MaxAttempts), 10),
			strconv.FormatInt(retryDelay, 10),
			strconv.FormatInt(config.RunRetentionMillis, 10),
			"NORMAL",
			strconv.FormatInt(config.VisibilityTimeoutMillis, 10),
			"0",
			"0",
			indexes.Prefix,
		},
	}
	return &RunRecoverRequest{state: &runRecoverRequestState{
		declaration: d,
		config:      config,
		description: view,
	}}, nil
}

// Description 业务作用：显式交付冻结恢复意图的身份、策略及共同线协议副本，供宿主核对恢复目标。
// 参数说明: 无。
// 返回：完整9键10参数与重试延迟；数组按值复制，空请求拒绝。修改副本不撤销旧owner、不证明可恢复或打开新attempt。
func (r *RunRecoverRequest) Description() (RunRecoverRequestDescription, error) {
	if r == nil || r.state == nil {
		return RunRecoverRequestDescription{}, ErrRunRecoverRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不隐式披露恢复目标及来源。
// 参数说明: 无。
// 返回：固定恢复请求类别，不触发状态读取或恢复动作。
func (r RunRecoverRequest) String() string {
	return "job.RunRecoverRequest"
}

// GoString 业务作用：详细格式化仍保持恢复命令材料不透明。
// 参数说明: 无。
// 返回：固定类别摘要，不输出业务身份或索引。
func (r RunRecoverRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录恢复命令、策略或业务目标。
// 参数说明: 无。
// 返回：固定字符串属性，不转移持久或本地执行权。
func (r RunRecoverRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
