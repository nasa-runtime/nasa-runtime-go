package job

import (
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

var ErrRunRenewRequest = errors.New("nadis/job: run renewal request rejected")

type RunRenewRequestDescription struct {
	Qualifier    string
	Namespace    string
	Shard        uint32
	JobName      string
	WorkerName   string
	RunID        string
	ExecutorID   string
	AttemptToken int64
	Keys         [3]string
	Arguments    [4]string
}

type RunRenewRequest struct {
	state *runRenewRequestState
}

type runRenewRequestState struct {
	declaration *executorDeclarationState
	config      RuntimeConfig
	description RunRenewRequestDescription
}

// NewRunRenewRequest 业务作用：从原私有普通任务声明冻结单次续租的身份、token、同槽键及租期，防止等待期间改绑另一来源或执行器。
// 参数说明：
// - declaration：本profile原Keyspace及完整运行配置的普通任务声明；公开描述不能反向构造来源证据。
// - runID：32字符小写hex运行身份，不证明Run存在或正由本执行器持有。
// - attemptToken：宿主明确提供的当前持久token，必须处于共同正精确整数域；数值合法不代表仍有执行权。
// 返回：不持有客户端的不可变数据请求；非法来源、Fanout角色或身份整体拒绝且无Redis操作。不确认布局、更新租约、读取取消信号、授予本地执行窗口或启动续租监督。
func (p *RuntimeProfile) NewRunRenewRequest(declaration *ExecutorDeclaration, runID string, attemptToken int64) (*RunRenewRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 私有来源及全部参数须同时一致；相同持久指纹不能抹去本地预算或声明归属的差异。
	if declaration == nil || declaration.state == nil || declaration.state.keyspace != s.layout.keyspace || declaration.state.config != s.description.Config {
		return nil, ErrRunRenewRequest
	}
	d := declaration.state
	// 普通续租与跨槽创建intent具有不同权威，角色不符或token越出共同精确域时不能形成可发送材料。
	if d.description.FanoutCapable || d.definition.description.Trigger == TriggerFanoutOnly || !canonicalRunID(runID) || attemptToken <= 0 || attemptToken > MaxPersistentInteger {
		return nil, ErrRunRenewRequest
	}
	keyspace := &Keyspace{state: d.keyspace}
	definition := d.definition.description
	shard, err := keyspace.ScheduleShard(definition.Name)
	if err != nil {
		return nil, ErrRunRenewRequest
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return nil, ErrRunRenewRequest
	}
	run, err := keyspace.Run(shard, runID)
	if err != nil {
		return nil, ErrRunRenewRequest
	}
	config := s.description.Config
	view := RunRenewRequestDescription{
		Qualifier:    d.keyspace.config.Qualifier,
		Namespace:    d.keyspace.config.Namespace,
		Shard:        shard,
		JobName:      definition.Name,
		WorkerName:   definition.WorkerName,
		RunID:        strings.Clone(runID),
		ExecutorID:   d.identity.description.ExecutorID,
		AttemptToken: attemptToken,
		Keys: [3]string{
			run,
			indexes.Leases,
			indexes.Waiting,
		},
		Arguments: [4]string{
			strings.Clone(runID),
			d.identity.description.ExecutorID,
			strconv.FormatInt(attemptToken, 10),
			strconv.FormatInt(config.LeaseMillis, 10),
		},
	}
	return &RunRenewRequest{state: &runRenewRequestState{
		declaration: d,
		config:      config,
		description: view,
	}}, nil
}

// Description 业务作用：显式交付单次普通续租共同线协议的独立副本，供宿主核对原身份与参数。
// 参数说明: 无。
// 返回：原3键及4参数；数组按值复制，空请求拒绝。修改副本不改变原请求，不证明owner/token、租约或本地安全窗口有效。
func (r *RunRenewRequest) Description() (RunRenewRequestDescription, error) {
	if r == nil || r.state == nil {
		return RunRenewRequestDescription{}, ErrRunRenewRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不隐式披露普通续租的来源、执行器或token。
// 参数说明: 无。
// 返回：固定数据类别摘要，不读取Redis或续期。
func (r RunRenewRequest) String() string {
	return "job.RunRenewRequest"
}

// GoString 业务作用：详细格式化仍保持续租命令材料不透明。
// 参数说明: 无。
// 返回：固定数据类别摘要，不展开身份或续租参数。
func (r RunRenewRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动展开可关联当前attempt的续租材料。
// 参数说明: 无。
// 返回：固定字符串属性，不转移持久或本地执行权。
func (r RunRenewRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
