package napp

import (
	"context"
	"errors"
	"math"
)

// Publish 业务作用：准备独立候选后原子切换新请求的完整视图，并保留旧代直到所有已选中它的调用真实退出。
// 参数说明：
// - ctx：候选准备、提交前复核和旧代等待预算；发布后取消不撤回新代，也不取消旧请求。
// - expected：宿主准备候选时的当前版本，必须仍匹配且未耗尽。
// - next：完整已绑定视图，版本必须为expected加一，调用期间保持句柄稳定；宿主事先完成来源复验与目标应用事实。
// 返回：报告分别说明发布与旧代退役；Published为true时即使等待失败新代也已生效，旧代未退役时下一次Publish立即拒忙。
func (s *ConfigRequestStore) Publish(ctx context.Context, expected uint64, next *ConfigView) (report ConfigRequestPublication, err error) {
	return s.publishConfigRequests(ctx, expected, next, nil)
}

// publishConfigRequests 业务作用：在独立材料完整准备后复核来源资格，再进入唯一请求选代提交点。
// 参数说明：
// - ctx：候选准备、提交复核与旧代等待预算。
// - expected：必须仍匹配的当前版本。
// - next：完整同代候选。
// - validate：可选的内部来源复验，在锁外执行且不授予其它发布者资格。
// 返回：保持实际发布和退役事实；复验失败清除未发布材料，异常停止后续动作。
func (s *ConfigRequestStore) publishConfigRequests(ctx context.Context, expected uint64, next *ConfigView, validate func() error) (report ConfigRequestPublication, err error) {
	var state *configRequestState
	var candidate *ConfigViewOwner
	entered, normal := false, false
	defer func() {
		if !entered {
			observeConfigRequests(2, normal, err)
			return
		}
		observed := false
		defer func() {
			if !normal || !observed {
				state.protectRequests()
			}
			state.mu.Lock()
			state.preparing = false
			state.mu.Unlock()
			state.advanceRetirement()
		}()
		if !normal {
			// 异常返回不能继续假定候选准备或发布观测完整，先拒绝新动作再进行材料清理及日志。
			state.protectRequests()
		}
		if candidate != nil && !report.Published {
			// 候选未发布时没有外部读者，必须在拒绝日志之前完成其独立材料退役。
			if closeErr := candidate.Close(context.Background()); closeErr != nil {
				state.protectRequests()
				err = errors.Join(err, ErrConfigRequestsFailed)
			}
		}
		observeConfigRequests(2, normal, err)
		observed = true
	}()
	if ctx == nil || s == nil || s.state == nil || !validStoredView(next) || expected == 0 {
		normal = true
		return report, ErrConfigRequestsInvalid
	}
	state = s.state
	state.mu.Lock()
	if state.failed {
		state.mu.Unlock()
		normal = true
		return report, ErrConfigRequestsFailed
	}
	if state.stopped {
		state.mu.Unlock()
		normal = true
		return report, ErrConfigRequestsClosed
	}
	if state.preparing || state.retiring != nil {
		state.mu.Unlock()
		normal = true
		return report, ErrConfigRequestsBusy
	}
	if state.current.version != expected {
		state.mu.Unlock()
		normal = true
		return report, ErrConfigVersionStale
	}
	if expected == math.MaxUint64 {
		state.mu.Unlock()
		normal = true
		return report, ErrConfigVersionExhausted
	}
	if next.snapshot.version != expected+1 {
		state.mu.Unlock()
		normal = true
		return report, ErrConfigVersionStale
	}
	// 唯一准备名额也计入两代上限，旧代尚未退役时不能再复制第三份材料。
	state.preparing = true
	entered = true
	options := state.options
	state.mu.Unlock()
	candidate, err = NewConfigViewOwner(ctx, next, options)
	if err != nil {
		normal = true
		return report, err
	}
	if validate != nil {
		// 来源复验必须晚于材料复制等实际准备；不能在发布锁内执行外部读取或诊断。
		if err := validate(); err != nil {
			normal = true
			return report, err
		}
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return report, err
	}
	prepared := &configRequestGeneration{
		owner:   candidate,
		version: candidate.view.snapshot.version,
		done:    make(chan struct{}),
	}
	state.mu.Lock()
	if state.stopped {
		state.mu.Unlock()
		normal = true
		return report, ErrConfigRequestsClosed
	}
	if prepared.version != expected+1 {
		state.mu.Unlock()
		normal = true
		return report, ErrConfigVersionStale
	}
	previous := state.current
	// 与请求选代共用门禁：先完整替换当前代并标记旧代，再在锁外等待；旧请求的资格由其已登记责任保护。
	state.current = prepared
	state.retiring = previous
	previous.retired = true
	report = ConfigRequestPublication{
		PreviousVersion: previous.version,
		Version:         prepared.version,
		Published:       true,
	}
	state.mu.Unlock()
	applicationLogger.Info("managed configuration generation published", "operation", "config_requests_published", "previous_version", report.PreviousVersion, "version", report.Version)
	state.advanceRetirement()
	err = waitConfigRequestCompletion(ctx, previous.done, func() error {
		state.mu.Lock()
		defer state.mu.Unlock()
		return previous.err
	})
	state.mu.Lock()
	report.RetirementComplete = previous.finished
	state.mu.Unlock()
	normal = true
	return report, err
}

// waitConfigRequestCompletion 业务作用：等待已经取得唯一责任的真实清理，已完成事实优先于随后到达的取消。
// 参数说明：
// - ctx：当前等待预算，不取消承担真实清理的调用。
// - done：唯一清理及其日志真正结束后关闭的通知。
// - result：完成之后读取固定裁决，不得重新启动动作。
// 返回：真实终态结果，或仍未完成时的context错误；超时不会删除原责任。
func waitConfigRequestCompletion(ctx context.Context, done <-chan struct{}, result func() error) error {
	select {
	case <-done:
		return result()
	default:
	}
	select {
	case <-done:
		return result()
	case <-ctx.Done():
		select {
		case <-done:
			return result()
		default:
		}
		return ctx.Err()
	}
}
