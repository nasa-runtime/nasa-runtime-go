package napart

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

const DefaultRunner = "default"

var (
	ErrRegistryFull     = errors.New("napart: runner registry full")
	ErrConfigConflict   = errors.New("napart: runner configuration conflict")
	ErrGenerationActive = errors.New("napart: prior generation still active")
)

// RunnerRegistry 在进程内隔离名称空间，已登记的名称及配置一直保留到注册表释放。
type RunnerRegistry struct {
	mu       sync.Mutex
	limit    int
	stopping int
	names    map[string]*NamedRunner
}

type NamedRunner struct {
	limits   TypedLimits
	registry *RunnerRegistry
	name     string
	config   RunnerConfig
	mu       sync.Mutex
	current  *RunnerHandle
}

// RunnerHandle 只持有一个代次的提交权，停机后旧句柄不能跟随新代次。
type RunnerHandle struct {
	name   string
	epoch  uint64
	runner *Runner
	force  context.Context
	cancel context.CancelFunc
}

type RunnerReport struct {
	Name      string
	Epoch     uint64
	Converged bool
	Snapshot  RunnerSnapshot
	Err       error
}

type StopAllReport struct {
	Converged bool
	Runners   []RunnerReport
}

// NewRunnerRegistry 业务作用：创建独立的命名空间，避免动态名称无限占用资源。
// 参数说明：
// - limit：最多登记的不同名称数，零选择默认上限 64。
// 返回：成功返回空注册表，负值或超过 4096 时返回 ErrInvalid。
func NewRunnerRegistry(limit int) (*RunnerRegistry, error) {
	if limit == 0 {
		limit = 64
	}
	if limit < 1 || limit > 4096 {
		return nil, ErrInvalid
	}
	return &RunnerRegistry{
		limit: limit,
		names: make(map[string]*NamedRunner),
	}, nil
}

// GetOrCreate 业务作用：首次登记冻结执行配置，同一注册表内的同名调用复用控制权。
// 参数说明：
// - name：无首尾空白、控制字符的 UTF-8 名称，最多 128 字节。
// - config：分区数、容量和可比较的准入身份。
// 返回：未自动启动的控制对象或已有对象，配置非法、同名冲突、满额或集中停机时拒绝。
func (r *RunnerRegistry) GetOrCreate(name string, config RunnerConfig) (*NamedRunner, error) {
	return r.register(name, config, TypedLimits{})
}

// register 业务作用：在同一名称表中冻结分区与类型调度模式。
// 参数说明：
// - name：稳定的执行域名称。
// - config：执行容量与准入对象。
// - limits：任务类型与证据容量，零值使用普通队列。
// 返回：对应名称的唯一控制对象，冻结配置不一致时拒绝复用。
func (r *RunnerRegistry) register(name string, config RunnerConfig, limits TypedLimits) (*NamedRunner, error) {
	if r == nil || name == "" || len(name) > 128 || !utf8.ValidString(name) || strings.TrimSpace(name) != name ||
		strings.IndexFunc(name, unicode.IsControl) >= 0 || config.Partitions < 1 || config.Partitions > 65536 ||
		config.Capacity < 1 || config.Capacity > 1048576 {
		return nil, ErrInvalid
	}
	if config.Admission != nil {
		v := reflect.ValueOf(config.Admission)
		// 身份不可比较或为空时不能证明准入来自相同的控制对象。
		if !v.Comparable() || ((v.Kind() == reflect.Pointer || v.Kind() == reflect.Chan) && v.IsNil()) {
			return nil, ErrInvalid
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := r.names[name]; n != nil {
		if n.config != config || n.limits != limits {
			return nil, ErrConfigConflict
		}
		return n, nil
	}
	// 集中停机期间禁止登记新名字，避免绕过已截取的停机清单。
	if r.stopping != 0 {
		return nil, ErrClosed
	}
	if len(r.names) >= r.limit {
		return nil, ErrRegistryFull
	}
	n := &NamedRunner{
		limits:   limits,
		registry: r,
		name:     name,
		config:   config,
	}
	r.names[name] = n
	return n, nil
}

// Get 业务作用：仅查询已注册的执行域，不消耗名称容量。
// 参数说明：
// - name：首次登记使用的精确名称。
// 返回：控制对象及是否已登记。
func (r *RunnerRegistry) Get(name string) (*NamedRunner, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.names[name]
	return n, ok
}

// Start 业务作用：在上一代真实退出后启动新一代并发布只提交句柄。
// 参数说明：无。
// 返回：新的提交权；上一代存活、代次耗尽、集中停机或创建失败时不替换旧代。
func (n *NamedRunner) Start() (*RunnerHandle, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.registry.mu.Lock()
	blocked := n.registry.stopping != 0
	n.registry.mu.Unlock()
	if blocked {
		return nil, ErrClosed
	}
	epoch := uint64(1)
	if prev := n.current; prev != nil {
		// 只有所有 worker 与收尾路径退出才可复用名称，停止请求和等待超时均不足以交权。
		select {
		case <-prev.runner.done:
			prev.cancel()
		default:
			return nil, ErrGenerationActive
		}
		epoch = prev.epoch + 1
		if epoch == 0 {
			return nil, ErrInvalid
		}
	}
	runner, err := newRunner(n.config, n.limits)
	if err != nil {
		return nil, err
	}
	force, cancel := context.WithCancel(context.Background())
	// 全部 worker 建立后再一次性发布提交权，旧句柄始终指向原执行域。
	n.current = &RunnerHandle{
		name:   n.name,
		epoch:  epoch,
		runner: runner,
		force:  force,
		cancel: cancel,
	}
	return n.current, nil
}

// Handle 业务作用：读取当前代次的业务句柄，不授予启停权。
// 参数说明：无。
// 返回：尚未启动时为 nil，停机后保留最后一代以供核验。
func (n *NamedRunner) Handle() *RunnerHandle {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.current
}

// TrySubmit 业务作用：向指定代次提交可以响应强制停机的任务。
// 参数说明：
// - ctx：业务取消信号与上下文。
// - key：本地路由键。
// - task：必须在所有副作用结束后才返回的任务。
// 返回：真实受理后返回票据，未启动或停止后拒绝。
func (h *RunnerHandle) TrySubmit(ctx context.Context, key string, task func(context.Context) error) (*Submission, error) {
	if h == nil || h.runner == nil {
		return nil, ErrClosed
	}
	if h.runner.typed != nil {
		return h.runner.TrySubmit(ctx, key, task)
	}
	if task == nil {
		return nil, ErrInvalid
	}
	return h.runner.TrySubmit(ctx, key, func(parent context.Context) error {
		child, cancel := context.WithCancel(parent)
		stop := context.AfterFunc(h.force, cancel)
		defer cancel()
		defer stop()
		// 取消回调是异步的，出队时必须再次确认该代次没有撤销执行权。
		if err := h.force.Err(); err != nil {
			return err
		}
		return task(child)
	})
}

// Report 业务作用：报告同一代次的任务统计与真实退出证明。
// 参数说明：无。
// 返回：未启动时视为空闲，已启动时只有 worker 全部退出才收敛。
func (h *RunnerHandle) Report() RunnerReport {
	if h == nil || h.runner == nil {
		return RunnerReport{Converged: true}
	}
	report := RunnerReport{
		Name:  h.name,
		Epoch: h.epoch,
	}
	select {
	case <-h.runner.done:
		report.Converged = true
	default:
	}
	report.Snapshot = h.runner.Snapshot()
	return report
}

// Stop 业务作用：撤回准入并观察当前代次的无损排干。
// 参数说明：
// - ctx：本次观察期限。
// 返回：超时保留执行域及所有责任，可继续等待。
func (n *NamedRunner) Stop(ctx context.Context) RunnerReport {
	return n.stop(ctx, false)
}

// ForceStop 业务作用：显式撤回准入并请求当前代次的任务协作取消。
// 参数说明：
// - ctx：本次观察期限。
// 返回：忽略取消的任务仍持有许可，真实退出前报告未收敛。
func (n *NamedRunner) ForceStop(ctx context.Context) RunnerReport {
	return n.stop(ctx, true)
}

// stop 业务作用：锁定操作目标代次，避免等待者误停后续启动的执行域。
// 参数说明：
// - ctx：本次观察期限。
// - force：是否允许跳过未开始的业务并取消在途任务。
// 返回：目标代次的停机报告，无执行域时直接收敛。
func (n *NamedRunner) stop(ctx context.Context, force bool) RunnerReport {
	h := n.Handle()
	if h == nil {
		return RunnerReport{
			Name:      n.name,
			Converged: true,
		}
	}
	// 先关闭新提交，再选择是否取消已受理任务，避免产生新的无人执行责任。
	h.runner.StopAdmission()
	if force {
		h.runner.cancelTyped()
		h.cancel()
	}
	err := h.runner.Wait(ctx)
	report := h.Report()
	if !report.Converged {
		report.Err = err
	}
	return report
}

// StopAll 业务作用：冻结新启动，向所有已登记执行域发出停止请求后共享期限等待。
// 参数说明：
// - ctx：全部执行域共用的等待期限。
// 返回：按名称排序的每代停机结果，存在未退出 worker 时整体不收敛。
func (r *RunnerRegistry) StopAll(ctx context.Context) StopAllReport {
	r.mu.Lock()
	r.stopping++
	list := make([]*NamedRunner, 0, len(r.names))
	for _, n := range r.names {
		list = append(list, n)
	}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.stopping--
		r.mu.Unlock()
	}()
	sort.Slice(list, func(i, j int) bool {
		return list[i].name < list[j].name
	})
	// 所有域先摘流，较慢的域不能让其他域在等待期间继续接单。
	for _, n := range list {
		if h := n.Handle(); h != nil {
			h.runner.StopAdmission()
		}
	}
	result := StopAllReport{Converged: true}
	for _, n := range list {
		report := n.Stop(ctx)
		result.Runners = append(result.Runners, report)
		result.Converged = result.Converged && report.Converged
	}
	return result
}

// RequestStop 业务作用：仅撤销当前代次准入，允许多个执行域先统一摘流再等待。
// 参数说明：无。
// 返回：不等待排干，已登记而未启动的执行域保持空闲。
func (n *NamedRunner) RequestStop() {
	if h := n.Handle(); h != nil {
		h.runner.StopAdmission()
	}
}

// Stopping 业务作用：让宿主监督固定代次的准入丧失，避免沿用过期健康证据。
// 参数说明：无。
// 返回：开始停止时关闭的只读信号，不表示排干已经完成。
func (h *RunnerHandle) Stopping() <-chan struct{} {
	return h.runner.stopping
}
