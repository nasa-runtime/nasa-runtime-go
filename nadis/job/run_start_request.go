package job

import (
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

var ErrRunStartRequest = errors.New("nadis/job: run start request rejected")

type RunStartRequestDescription struct {
	Qualifier  string
	Namespace  string
	Shard      uint32
	JobName    string
	WorkerName string
	RunID      string
	ExecutorID string
	MessageID  string
	Keys       [11]string
	Arguments  [20]string
}

type RunStartRequest struct {
	state *runStartRequestState
}

type runStartRequestState struct {
	declaration *executorDeclarationState
	config      RuntimeConfig
	description RunStartRequestDescription
}

// NewRunStartRequest 业务作用：从原私有普通任务声明冻结领取attempt所需的身份、同槽键和参数，避免读取到消息后改绑来源、合同或执行器。
// 参数说明：
// - declaration：本profile原Keyspace及完整运行配置形成的执行器声明，必须为普通任务角色；不从可修改的描述反向构造。
// - runID：32字符小写hex运行身份，不证明Run存在或已分配给本执行器。
// - messageID：原Dispatch消息ID，两个组成部分采用完整无符号64位规范十进制，不能为0-0。
// 返回：不持有客户端的不可变数据请求，非法来源、角色、身份或消息整体拒绝且无Redis操作；不确认布局、登记Handler、借用本地执行槽、ACK消息或取得执行租约。
func (p *RuntimeProfile) NewRunStartRequest(declaration *ExecutorDeclaration, runID, messageID string) (*RunStartRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 相同公开字段不构成来源证据；本地配置差异也不能因共同持久指纹相同而混入另一份领取请求。
	if declaration == nil || declaration.state == nil || declaration.state.keyspace != s.layout.keyspace || declaration.state.config != s.description.Config {
		return nil, ErrRunStartRequest
	}
	d := declaration.state
	if d.description.FanoutCapable || d.definition.description.Trigger == TriggerFanoutOnly || !canonicalRunID(runID) || !manualFireStreamID(messageID) {
		return nil, ErrRunStartRequest
	}
	keyspace := &Keyspace{
		state: d.keyspace,
	}
	definition := d.definition.description
	shard, err := keyspace.ScheduleShard(definition.Name)
	if err != nil {
		return nil, ErrRunStartRequest
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return nil, ErrRunStartRequest
	}
	job, err := keyspace.Job(shard, definition.Name)
	if err != nil {
		return nil, ErrRunStartRequest
	}
	run, err := keyspace.Run(shard, runID)
	if err != nil {
		return nil, ErrRunStartRequest
	}
	dispatch, err := keyspace.Dispatch(shard, definition.WorkerName)
	if err != nil {
		return nil, ErrRunStartRequest
	}
	concurrency, err := definition.Concurrency.WireName()
	if err != nil {
		return nil, ErrRunStartRequest
	}
	config := s.description.Config
	overflow, err := config.SerialOverflowPolicy.WireName()
	if err != nil {
		return nil, ErrRunStartRequest
	}
	request := RunStartRequestDescription{
		Qualifier:  d.keyspace.config.Qualifier,
		Namespace:  d.keyspace.config.Namespace,
		Shard:      shard,
		JobName:    definition.Name,
		WorkerName: definition.WorkerName,
		RunID:      strings.Clone(runID),
		ExecutorID: d.identity.description.ExecutorID,
		MessageID:  strings.Clone(messageID),
		Keys: [11]string{
			run,
			indexes.Leases,
			indexes.Visible,
			indexes.Running,
			job.WaitQueue,
			indexes.Fences,
			dispatch,
			indexes.Completion,
			job.Definition,
			indexes.Schedule,
			indexes.Control,
		},
		Arguments: [20]string{
			definition.Name,
			strings.Clone(runID),
			d.identity.description.ExecutorID,
			strings.Clone(messageID),
			strconv.FormatInt(config.LeaseMillis, 10),
			concurrency,
			strconv.FormatInt(int64(config.MaxSerialBacklog), 10),
			strconv.FormatInt(config.VisibilityTimeoutMillis, 10),
			s.layout.description.DispatchGroup,
			strconv.FormatInt(config.RunRetentionMillis, 10),
			"NORMAL",
			overflow,
			strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
			strconv.FormatInt(definition.DefinitionRevision, 10),
			strconv.FormatInt(definition.ContractRevision, 10),
			definition.SchemaID,
			definition.WireCodecs,
			indexes.Prefix,
			d.keyspace.config.Qualifier,
			strconv.FormatInt(config.MaxScanIntervalMillis, 10),
		},
	}
	return &RunStartRequest{
		state: &runStartRequestState{
			declaration: d,
			config:      config,
			description: request,
		},
	}, nil
}

// Description 业务作用：显式交付固定普通领取命令的独立值副本，供宿主核对身份和共同线协议，不转移当前执行权限。
// 参数说明: 无。
// 返回：原11个键及20个十进制或协议文本参数；两个数组按值复制。空请求拒绝，修改副本不改变原请求，不证明消息归属、Handler容量或持久租约。
func (r *RunStartRequest) Description() (RunStartRequestDescription, error) {
	if r == nil || r.state == nil {
		return RunStartRequestDescription{}, ErrRunStartRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不输出领取请求的来源、执行器、消息或合同材料。
// 参数说明: 无。
// 返回：固定请求类别摘要。
func (r RunStartRequest) String() string {
	return "job.RunStartRequest"
}

// GoString 业务作用：详细格式化仍保持原领取命令不透明。
// 参数说明: 无。
// 返回：固定类别摘要，不读取Redis或展开原参数。
func (r RunStartRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开可关联普通Run、执行器与Dispatch消息的材料。
// 参数说明: 无。
// 返回：固定字符串属性，不记录身份或获得执行权。
func (r RunStartRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
