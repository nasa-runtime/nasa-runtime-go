package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

//go:embed lua/renew_run.lua
var renewRunScript string

var (
	ErrRunRenewRejected = errors.New("nadis/job: run renewal refused")
	ErrRunRenewUnknown  = errors.New("nadis/job: run renewal outcome unknown")
)

// RenewRun 业务作用：在原普通Run身份及仍存活的持久租约内执行一次续租，完整交付新截止与取消信号，不复活失权token。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用；来源额度保留到真实命令、完整解释和终态日志退出。
// - request：本profile原私有来源及完整运行参数的冻结普通续租请求，不接受描述重建或Fanout角色。
// 返回：完整持久回执；已知拒绝带回执及ErrRunRenewRejected，异常或畸形回复为nil及Unknown，可能已部分续期。不自动重发、不建立本地租约安全窗口、不启动Handler或续租监督；完整ACK不因随后取消丢失。
func (p *RuntimeProfile) RenewRun(ctx context.Context, request *RunRenewRequest) (result *RunRenewResult, err error) {
	return p.renewRun(ctx, request, nil)
}

// renewRun 业务作用：为原普通续租保留统一协议与真实退出边界，受管owner在终态日志前先观察已经确定的取消或失败。
// 参数说明：
// - ctx：原单次命令预算，不重建截止。
// - request：原私有普通续租请求。
// - observer：仅受管调用传入的原attempt，nil保持独立持久入口，不授予新窗口。
// 返回：原完整回执或固定错误；只提前发布保护，成功预算仍在全部日志退出后由RunAttempt采用。
func (p *RuntimeProfile) renewRun(ctx context.Context, request *RunRenewRequest, observer *runAttemptState) (result *RunRenewResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.declaration.keyspace != s.layout.keyspace || request.state.config != s.description.Config {
		return nil, ErrRunRenewRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	// 共同布局和运行参数须先确认；固定命令不能越过另一份合同的拒绝或未知结局。
	if err := p.Confirm(ctx); err != nil {
		s.observeRunRenew(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeRunRenew(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消只终止等待意图，不能把仍可能续期租约的真实调用当成资源已退出。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrRunRenewUnknown
		}
		if observer != nil {
			observer.observeManagedRenewalReply(result, err)
		}
		// 原续租owner已先处理回执，节点共同门禁也必须在低层未知日志之前关闭。
		protectOrdinaryUnknown(ctx, err)
		s.observeRunRenew(result, err)
	}()
	if decision := s.runRenewBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob run renewal capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "run_renew",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	view := request.state.description
	keyspace := &Keyspace{state: request.state.declaration.keyspace}
	indexes, keyErr := keyspace.Shard(view.Shard)
	job, jobErr := keyspace.Job(view.Shard, view.JobName)
	if keyErr != nil || jobErr != nil {
		completed = true
		return nil, ErrRunRenewRequest
	}
	keys := append(view.Keys[:], indexes.Running, indexes.Fences, job.Definition)
	args := make([]any, 0, 13)
	for _, value := range view.Arguments {
		args = append(args, value)
	}
	definition := request.state.declaration.definition.description
	concurrency, _ := definition.Concurrency.WireName()
	args = append(args,
		view.JobName,
		view.WorkerName,
		view.Qualifier,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		strconv.FormatInt(definition.DefinitionRevision, 10),
		strconv.FormatInt(definition.ContractRevision, 10),
		definition.SchemaID,
		definition.WireCodecs,
		concurrency,
	)
	raw, commandErr := s.layout.source.client.Eval(ctx, renewRunScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrRunRenewUnknown
	} else {
		result, err = parseRunRenewReply(raw, request.state.config.LeaseMillis)
	}
	completed = true
	return result, err
}

// parseRunRenewReply 业务作用：整体核对普通续租的服务端时刻、精确租期和取消信号，畸形回执不变成可用窗口。
// 参数说明：
// - raw：一次真实命令回复，只接纳固定数组与文本。
// - leaseMillis：原请求冻结的正租期，用于核对截止的精确加法关系。
// 返回：单项已知拒绝或完整四字段OK；未知、额外字段、非法整数或不一致截止整体Unknown，无部分事实。
func parseRunRenewReply(raw any, leaseMillis int64) (*RunRenewResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return nil, ErrRunRenewUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrRunRenewUnknown
	}
	code, err := ParseRunRenewCode(name)
	if err != nil {
		return nil, ErrRunRenewUnknown
	}
	if code != RunRenewOK {
		if len(fields) != 1 {
			return nil, ErrRunRenewUnknown
		}
		return &RunRenewResult{description: &RunRenewResultDescription{Code: code}}, ErrRunRenewRejected
	}
	if len(fields) != 4 {
		return nil, ErrRunRenewUnknown
	}
	var values [2]int64
	for index, field := range fields[1:3] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrRunRenewUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 {
			return nil, ErrRunRenewUnknown
		}
		values[index] = value
	}
	if leaseMillis <= 0 || leaseMillis > MaxPersistentInteger-values[0] || values[1] != values[0]+leaseMillis {
		return nil, ErrRunRenewUnknown
	}
	cancel, ok := fields[3].(string)
	if !ok || len(cancel) > 16 {
		return nil, ErrRunRenewUnknown
	}
	if cancel != "" {
		if _, err := runRecordInteger(cancel); err != nil {
			return nil, ErrRunRenewUnknown
		}
	}
	return &RunRenewResult{description: &RunRenewResultDescription{
		Code:                  code,
		RedisNow:              values[0],
		LeaseUntil:            values[1],
		CancellationRequested: cancel != "",
	}}, nil
}
