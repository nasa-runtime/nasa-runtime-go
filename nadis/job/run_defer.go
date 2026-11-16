package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

//go:embed lua/defer_run.lua
var deferRunScript string

var (
	ErrRunDeferRejected = errors.New("nadis/job: run deferral refused")
	ErrRunDeferUnknown  = errors.New("nadis/job: run deferral outcome unknown")
)

// DeferRun 业务作用：在原来源内延后普通QUEUED Run并确认当前消息，删除fence内Run直接持久终态化。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用，真实I/O、解释和日志退出前持续保留来源额度。
// - request：本profile原来源及完整配置的冻结普通延后请求，仅指向原Worker Stream。
// 返回：完整DEFERRED、STALE或JOB_DELETED事实；已知保护拒绝保留类别，命令异常或畸形回复Unknown且可能已部分提交。不重发、不自动唤醒、执行Handler或推断PEL已接管。
func (p *RuntimeProfile) DeferRun(ctx context.Context, request *RunDeferRequest) (result *RunDeferResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.keyspace != s.layout.keyspace || request.state.config != s.description.Config {
		return nil, ErrRunDeferRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	// 延后和消息确认必须服从共同布局及运行声明，不让可见索引跨越来源或参数分歧。
	if err := p.Confirm(ctx); err != nil {
		s.observeRunDefer(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeRunDefer(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消不代表ACK或可见性没有写入，所有真实退出之前不能归还来源容量。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrRunDeferUnknown
		}
		// ACK及可见性可能已改变，先保留节点未知责任，不能让阻塞诊断开放后续消费。
		protectOrdinaryUnknown(ctx, err)
		s.observeRunDefer(result, err)
	}()
	s.recoverRunDeferCapacity()
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	view := request.state.description
	args := make([]any, 0, 9)
	for _, value := range view.Arguments {
		args = append(args, value)
	}
	args = append(args, view.JobName, view.WorkerName, view.Qualifier, strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10))
	raw, commandErr := s.layout.source.client.Eval(ctx, deferRunScript, view.Keys[:], args...).Result()
	if commandErr != nil {
		result, err = nil, ErrRunDeferUnknown
	} else {
		result, err = parseRunDeferReply(raw, s.description.Config.MinScanIntervalMillis)
	}
	completed = true
	return result, err
}

// parseRunDeferReply 业务作用：完整核对延后回执形状与本请求唤醒延迟，拒绝把部分或宽松文本解释为成功。
// 参数说明：
// - raw：一次真实命令原始回复，只接纳固定数组及有界文本。
// - delay：本请求冻结的正重新可见延迟。
// 返回：精确已知回执；拒绝类别带ErrRunDeferRejected，未知、额外字段或不一致延迟整体Unknown，无部分事实。
func parseRunDeferReply(raw any, delay int64) (*RunDeferResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 2 {
		return nil, ErrRunDeferUnknown
	}
	text, ok := fields[0].(string)
	if !ok || len(text) > 32 {
		return nil, ErrRunDeferUnknown
	}
	code, err := ParseRunDeferCode(text)
	if err != nil {
		return nil, ErrRunDeferUnknown
	}
	view := RunDeferResultDescription{Code: code}
	switch code {
	case RunDeferStale:
		if len(fields) != 1 {
			return nil, ErrRunDeferUnknown
		}
	case RunDeferDeferred:
		if len(fields) != 2 || delay <= 0 {
			return nil, ErrRunDeferUnknown
		}
		value, ok := fields[1].(string)
		if !ok || value != strconv.FormatInt(delay, 10) {
			return nil, ErrRunDeferUnknown
		}
		view.WakeDelayMillis = delay
	case RunDeferJobDeleted:
		if len(fields) != 2 || fields[1] != "-1" {
			return nil, ErrRunDeferUnknown
		}
		view.WakeDelayMillis = -1
	default:
		if len(fields) != 1 {
			return nil, ErrRunDeferUnknown
		}
		return &RunDeferResult{description: &view}, ErrRunDeferRejected
	}
	return &RunDeferResult{description: &view}, nil
}
