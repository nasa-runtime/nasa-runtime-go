package namappersqlite

import (
	"log/slog"
	"math"
	"sync"

	"nasa/nalog"
	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type callState struct {
	observer  *core.MapperCallObserver
	reader    core.MapperCallObserver
	mu        sync.Mutex
	skipped   uint64
	saturated bool
	fault     nalog.EventGate
}

type CallStatistics struct {
	Calls            []core.MapperCallSnapshot
	Skipped          uint64
	SkippedSaturated bool
}

type CallReader struct {
	state *callState
}

// observeCall 业务作用：以固定终态覆盖真实同步Mapper调用，不让观测拒绝代替原Source资格门禁或遍历宿主原因。
// 参数说明：
// - state：为原client目录准备的固定观察域与原历史读者。
// - method：原目录方法身份，不按slot数字重绑。
// - action：执行原Source流程并交付固定终态，nil观察scope表示未登记且仍须照常完成原门禁。
// 返回：真实业务值与原错误；无法登记只累计跳过数并执行原action，不改变事务、预算或业务结果。
func observeCall[T any](state *callState, method core.MapperMethod, action func(*core.MapperCallScope) (T, core.MapperCallOutcome, error)) (T, error) {
	entered := false
	value, err := core.ObserveMapperCallWithOutcome(state.observer, method, func(scope *core.MapperCallScope) (T, core.MapperCallOutcome, error) {
		entered = true
		return action(scope)
	})
	if entered {
		return value, err
	}
	state.mu.Lock()
	if state.skipped == math.MaxUint64 {
		state.saturated = true
	} else {
		state.skipped++
	}
	state.mu.Unlock()
	// 观测没有SQL权威，必须仍由同一个原Source裁决；此处只记内存事实，不在入场前运行宿主日志。
	value, _, err = action(nil)
	return value, err
}

// observeRegistration 业务作用：只在已受理的原Source回调中记录观测降级与恢复，避免诊断越过真实资源责任。
// 参数说明：
// - registered：本次是否已经取得原固定观察scope。
// - sourceID：原来源数字身份，不包含路径或任意请求标签。
// 返回：降级有限WARN，下一次受理的成功登记恢复INFO；未受理Source调用仅保留跳过计数和原来源诊断。
func (s *callState) observeRegistration(registered bool, sourceID uint64) {
	if registered {
		if decision := s.fault.Recovery(); decision.Emit {
			mapperLogger.Info("SQLite Mapper logical observation resumed", "operation", "call_observation_recovered", "source_id", sourceID, "suppressed", decision.Suppressed)
		}
		return
	}
	if decision := s.fault.Failure(); decision.Emit {
		mapperLogger.Warn("SQLite Mapper logical observation unavailable", "operation", "call_observation_skipped", "source_id", sourceID, "suppressed", decision.Suppressed)
	}
}

// queryCallOutcome 业务作用：只按本包明确阶段及名义来源的固定取消事实归类逻辑终态，不访问宿主错误链。
// 参数说明：
// - err：本包原执行入口交付的结果，原宿主原因仍在私有链中。
// 返回：已知取消/期限、查询未命中或其它失败；映射/消费首错不会因原Source撤权后取消被降级。
func queryCallOutcome(err error) core.MapperCallOutcome {
	if err == nil {
		return core.MapperCallOK
	}
	if failure, ok := err.(*QueryError); ok && failure != nil {
		switch failure.Stage {
		case StageContext, StageDeadline:
			return core.MapperCallCancelled
		case StageNotFound:
			return core.MapperCallNotFound
		case StageSource:
			if original, ok := failure.cause.(*sqlite.BorrowError); ok && original.Cancellation() != nil {
				return core.MapperCallCancelled
			}
		}
	}
	return core.MapperCallError
}

// commandCallOutcome 业务作用：把命令已知终态投影到固定逻辑类别，成功计数不表示外层事务已经提交。
// 参数说明：
// - err：原命令执行结果，不展开宿主方法或正文。
// 返回：成功、明确取消或其它失败，直接/累计容量与结果拒绝保持Error。
func commandCallOutcome(err error) core.MapperCallOutcome {
	if err == nil {
		return core.MapperCallOK
	}
	if failure, ok := err.(*CommandError); ok && failure != nil {
		switch failure.Stage {
		case CommandCanceled, CommandDeadline:
			return core.MapperCallCancelled
		case CommandSource:
			if original, ok := failure.cause.(*sqlite.BorrowError); ok && original.Cancellation() != nil {
				return core.MapperCallCancelled
			}
		}
	}
	return core.MapperCallError
}

// CallReader 业务作用：绑定本client原固定观察域的只读历史入口，不暴露登记或更新观察的能力。
// 参数说明: 无。
// 返回：独立读者；无效client拒绝，读者不保留Source执行权限或管理全局生命周期。
func (c *Client) CallReader() (*CallReader, error) {
	if c == nil || c.state == nil || c.state.calls == nil {
		return nil, ErrInvalid
	}
	return &CallReader{state: c.state.calls}, nil
}

// Calls 业务作用：读取原client静态方法顺序的逻辑调用快照，不将其当成物理SQL尝试、行数或提交统计。
// 参数说明: 无。
// 返回：各方法内部自洽的独立快照；无效client拒绝，跳过数可由CallReader.Snapshot独立读取。
func (c *Client) Calls() ([]core.MapperCallSnapshot, error) {
	reader, err := c.CallReader()
	if err != nil {
		return nil, err
	}
	statistics, err := reader.Snapshot()
	return statistics.Calls, err
}

// CallMetrics 业务作用：把原client历史逻辑观察绑定为独立结构化指标与有界Prometheus源，不以未实现的物理观察补零。
// 参数说明：
// - limits：整份静态方法目录的正序列预算，每方法包含完整路径终态、直方图与在途gauge。
// 返回：原目录逻辑指标源；无效client或预算不符拒绝，不取得Source权限、安装HTTP路由或启动采集任务。
func (c *Client) CallMetrics(limits core.MapperMetricsLimits) (*core.MapperCallMetricsSource, error) {
	if c == nil || c.state == nil || c.state.calls == nil {
		return nil, ErrInvalid
	}
	state := c.state
	return core.NewMapperCallMetricsSource(core.MapperCallMetricsConfig{
		Catalog: &state.catalog,
		Calls:   &state.calls.reader,
		Limits:  limits,
	})
}

// Snapshot 业务作用：从原观察域复制完整有界历史与未登记计数，不因原来源关闭或公开client重赋值改绑。
// 参数说明: 无。
// 返回：每方法内部自洽的独立调用快照和跳过累计；不同方法及跳过数不是同一时刻原子快照，零值读者拒绝。
func (r *CallReader) Snapshot() (CallStatistics, error) {
	if r == nil || r.state == nil {
		return CallStatistics{}, ErrInvalid
	}
	state := r.state
	calls, err := state.reader.Snapshot()
	if err != nil {
		return CallStatistics{}, err
	}
	state.mu.Lock()
	skipped, saturated := state.skipped, state.saturated
	state.mu.Unlock()
	return CallStatistics{
		Calls:            calls,
		Skipped:          skipped,
		SkippedSaturated: saturated,
	}, nil
}

// String 业务作用：默认读者展示不展开方法目录、SQL模板或业务来源。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r CallReader) String() string {
	return "namappersqlite.CallReader"
}

// GoString 业务作用：详细读者格式化保持原观察材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (r CallReader) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不自动读取方法历史或展开观察目录。
// 参数说明: 无。
// 返回：固定摘要。
func (r CallReader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
