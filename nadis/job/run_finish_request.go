package job

import (
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"
)

// MaxRunFinishInputBytes限制完成摘要的原始输入，独立于持久摘要保留上限。
const MaxRunFinishInputBytes = 16 << 20

var ErrRunFinishRequest = errors.New("nadis/job: run finish request rejected")

type RunFinishRequestDescription struct {
	Qualifier        string
	Namespace        string
	Shard            uint32
	JobName          string
	WorkerName       string
	RunID            string
	ExecutorID       string
	AttemptToken     int64
	ResultCode       ResultCode
	ResultSummary    string
	RetryDelayMillis int64
	Keys             [10]string
	Arguments        [14]string
}

type RunFinishRequest struct {
	state *runFinishRequestState
}

type runFinishRequestState struct {
	declaration *executorDeclarationState
	config      RuntimeConfig
	description RunFinishRequestDescription
}

// NewRunFinishRequest 业务作用：从原私有普通任务声明冻结当前attempt的完成材料，使结果、重试预算与摘要在等待期间保持一致。
// 参数说明：
// - declaration：本profile原Keyspace及完整运行参数的普通任务声明，不接受描述重建或Fanout角色。
// - runID：32字符小写hex运行身份，不证明Run存在、owner/token有效或Handler已经退出。
// - attemptToken：宿主明确提交的当前持久token，须处于共同正精确整数域。
// - resultCode：共享Handler结果码，不根据摘要正文推断成功或重试。
// - summary：最多MaxRunFinishInputBytes的合法UTF-8摘要，按冻结MaxResultSummaryBytes在字符边界截断。
// 返回：不持有客户端的不可变10键14参数普通完成请求；非法来源、角色、身份、结果或摘要整体拒绝且无Redis操作。不释放租约、完成Handler、写Completion或建立新attempt。
func (p *RuntimeProfile) NewRunFinishRequest(declaration *ExecutorDeclaration, runID string, attemptToken int64, resultCode ResultCode, summary string) (*RunFinishRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 私有来源及全部参数须同时一致；相同持久指纹不能抹去本地预算或声明归属的差异。
	if declaration == nil || declaration.state == nil || declaration.state.keyspace != s.layout.keyspace || declaration.state.config != s.description.Config {
		return nil, ErrRunFinishRequest
	}
	d := declaration.state
	// 普通完成与Fanout聚合具有不同权威，角色不符或token越界时不能形成可提交材料。
	if d.description.FanoutCapable || d.definition.description.Trigger == TriggerFanoutOnly || !canonicalRunID(runID) || attemptToken <= 0 || attemptToken > MaxPersistentInteger {
		return nil, ErrRunFinishRequest
	}
	code, codeErr := resultCode.WireName()
	// 原始摘要先受独立输入预算约束，避免很小的保留上限仍引入无界UTF-8扫描或大块克隆。
	if codeErr != nil || len(summary) > MaxRunFinishInputBytes || !utf8.ValidString(summary) {
		return nil, ErrRunFinishRequest
	}
	keyspace := &Keyspace{state: d.keyspace}
	definition := d.definition.description
	shard, err := keyspace.ScheduleShard(definition.Name)
	if err != nil {
		return nil, ErrRunFinishRequest
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return nil, ErrRunFinishRequest
	}
	run, err := keyspace.Run(shard, runID)
	if err != nil {
		return nil, ErrRunFinishRequest
	}
	jobKeys, err := keyspace.Job(shard, definition.Name)
	if err != nil {
		return nil, ErrRunFinishRequest
	}
	dispatch, err := keyspace.Dispatch(shard, definition.WorkerName)
	if err != nil {
		return nil, ErrRunFinishRequest
	}
	config := s.description.Config
	bounded := summary
	limit := int(config.MaxResultSummaryBytes)
	if len(bounded) > limit {
		// 截断只丢弃完整UTF-8字符，不能把半个编码单元写进共享结果字段。
		for limit > 0 && !utf8.RuneStart(bounded[limit]) {
			limit--
		}
		bounded = bounded[:limit]
	}
	bounded = strings.Clone(bounded)
	retryDelay := ordinaryRunRetryDelay(definition.RetryDelayMillis, config.MaxRunDurationMillis, runID)
	view := RunFinishRequestDescription{
		Qualifier:        d.keyspace.config.Qualifier,
		Namespace:        d.keyspace.config.Namespace,
		Shard:            shard,
		JobName:          definition.Name,
		WorkerName:       definition.WorkerName,
		RunID:            strings.Clone(runID),
		ExecutorID:       d.identity.description.ExecutorID,
		AttemptToken:     attemptToken,
		ResultCode:       resultCode,
		ResultSummary:    bounded,
		RetryDelayMillis: retryDelay,
		Keys: [10]string{
			run,
			indexes.Leases,
			indexes.Visible,
			indexes.Waiting,
			indexes.Running,
			jobKeys.WaitQueue,
			indexes.Completion,
			dispatch,
			jobKeys.Definition,
			indexes.Schedule,
		},
		Arguments: [14]string{
			strings.Clone(runID),
			d.identity.description.ExecutorID,
			strconv.FormatInt(attemptToken, 10),
			definition.Name,
			code,
			bounded,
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
	return &RunFinishRequest{state: &runFinishRequestState{
		declaration: d,
		config:      config,
		description: view,
	}}, nil
}

// Description 业务作用：显式交付普通完成的身份、结果与共同线协议独立副本，供宿主核对原完成意图。
// 参数说明: 无。
// 返回：原10键14参数及已冻结摘要、重试延迟；数组按值复制。空请求拒绝，修改副本不释放执行权或证明业务已结束。
func (r *RunFinishRequest) Description() (RunFinishRequestDescription, error) {
	if r == nil || r.state == nil {
		return RunFinishRequestDescription{}, ErrRunFinishRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化不隐式披露普通完成的来源、执行器或token。
// 参数说明: 无。
// 返回：固定数据类别摘要，不读取Redis或提交结果。
func (r RunFinishRequest) String() string {
	return "job.RunFinishRequest"
}

// GoString 业务作用：详细格式化仍保持完成命令材料不透明。
// 参数说明: 无。
// 返回：固定数据类别摘要，不展开身份或完成参数。
func (r RunFinishRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动展开可关联当前attempt的完成材料。
// 参数说明: 无。
// 返回：固定字符串属性，不转移持久或本地执行权。
func (r RunFinishRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}

// ordinaryRunRetryDelay 业务作用：按稳定Run身份生成共同字符串哈希抖动，并受冻结最大执行时长钳制，保持重试可见时刻跨语言一致。
// 参数说明：
// - base：已验证定义的正重试延迟基数毫秒。
// - maximum：已验证运行参数的正最大执行时长毫秒。
// - runID：已验证的32字符小写hex身份，固定ASCII使历史UTF-16字符串哈希逐字符一致。
// 返回：min(base+floorMod(hash(runID),max(1,base/5)),maximum)，不访问Redis或产生随机值。
func ordinaryRunRetryDelay(base, maximum int64, runID string) int64 {
	var hash uint32
	for index := 0; index < len(runID); index++ {
		hash = 31*hash + uint32(runID[index])
	}
	span := base / 5
	if span < 1 {
		span = 1
	}
	jitter := int64(int32(hash)) % span
	if jitter < 0 {
		jitter += span
	}
	// 中间和可能超过持久精确域，先在本地整数域钳制，再把有限结果写入命令文本。
	delay := base + jitter
	if delay > maximum {
		return maximum
	}
	return delay
}
