package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"nasa/nasecret"
)

var (
	ErrConfigRequestsInvalid  = errors.New("napp: invalid managed configuration request operation")
	ErrConfigRequestsClosed   = errors.New("napp: managed configuration request admission closed")
	ErrConfigRequestsBusy     = errors.New("napp: configuration preparation or retirement pending")
	ErrConfigRequestsCapacity = errors.New("napp: managed configuration request capacity exceeded")
	ErrConfigRequestsFailed   = errors.New("napp: managed configuration publication or retirement failed")
)

// ConfigRequestStore 为请求原子选择完整同代视图，拥有当前代及至多一份候选或退役代材料和命名 HTTPS 池。
// 它是独立的受管发布入口，不与 ConfigStore 隐式同步，也不接管输入视图的材料。
type ConfigRequestStore struct {
	state *configRequestState
}

type configRequestState struct {
	mu         sync.Mutex
	current    *configRequestGeneration
	retiring   *configRequestGeneration
	options    nasecret.SnapshotOwnerOptions
	preparing  bool
	stopped    bool
	closing    bool
	announced  bool
	finalizing bool
	closed     bool
	failed     bool
	done       chan struct{}
}

type configRequestGeneration struct {
	owner    *ConfigViewOwner
	http     map[string]preparedNamedHTTPS
	version  uint64
	uses     int
	retired  bool
	closing  bool
	finished bool
	err      error
	done     chan struct{}
}

// ConfigRequestState 只提供有限的代号、责任计数和关闭事实，不包含配置、目标名或材料摘要。
type ConfigRequestState struct {
	Version         uint64
	Uses            int
	UseLimit        int
	RetiringVersion uint64
	RetiringUses    int
	Preparing       bool
	Stopped         bool
	Closing         bool
	// Closed 表示全部拥有代际的材料和连接池均已退役；Close 仍等待发布槽最终关闭日志。
	Closed bool
	Failed bool
}

// ConfigRequestPublication 区分新代已发布与旧代是否真正退役，错误不撤销已经完成的发布。
type ConfigRequestPublication struct {
	PreviousVersion    uint64
	Version            uint64
	Published          bool
	RetirementComplete bool
}

// NewConfigRequestStore 业务作用：以完整同代视图建立受管请求发布槽，独立保留材料并限定换代积累。
// 参数说明：
// - ctx：初值复制和交付前的取消与期限，不抢占同步清理或日志。
// - initial：宿主已准备并绑定有效同代材料的视图，输入材料仍由宿主负责。
// - options：每代正文、请求和复制额度，采用nasecret有限默认；当前与候选或退役代最多共两代。
// 返回：独立实例；准备声明的命名 HTTPS 池，不拨号。失败或异常清理未交付材料和连接池，不修改其它发布槽。
func NewConfigRequestStore(ctx context.Context, initial *ConfigView, options nasecret.SnapshotOwnerOptions) (result *ConfigRequestStore, err error) {
	var generation *configRequestGeneration
	normal, delivered := false, false
	defer func() {
		defer func() {
			if !delivered && generation != nil {
				// 构造日志也属于交付条件，异常时必须归还未开放的真实连接池和材料。
				generation.close()
			}
		}()
		observeConfigRequests(0, normal, err)
		delivered = normal && err == nil
	}()
	generation, err = prepareConfigRequestGeneration(ctx, initial, options, nil)
	if err != nil {
		normal = true
		return nil, err
	}
	state := generation.owner.Snapshot()
	if options.Bytes == 0 {
		options.Bytes = nasecret.MaxBytes
	}
	options.Uses, options.Copies = state.UseLimit, state.CopyLimit
	result = &ConfigRequestStore{state: &configRequestState{
		current: generation,
		options: options,
		done:    make(chan struct{}),
	}}
	normal = true
	return result, nil
}

// Use 业务作用：在一次短门禁中选择当前代并登记请求，避免换代清理越过尚未进入底层作用域的请求。
// 参数说明：
// - ctx：底层请求准入与业务回调使用的原预算，不抢占已进入的context方法、回调或日志。
// - action：同步请求，只从该ConfigReadView读取同代配置、状态和材料，应等待自己启动的子操作。
// 返回：保留业务错误、panic或Goexit；每代实际调用含底层准入及所有日志，全部结束才归还名额并接续旧代退役。
func (s *ConfigRequestStore) Use(ctx context.Context, action func(*ConfigReadView) error) error {
	if action == nil {
		return s.useConfigRequest(ctx, nil)
	}
	return s.useConfigRequest(ctx, func(view *ConfigReadView, _ *configRequestGeneration) error {
		return action(view)
	})
}

// useConfigRequest 业务作用：同时固定配置、材料和命名 HTTP 池的代次，并保持实际调用到真实退出。
// 参数说明：
// - ctx：底层请求的准入和业务预算。
// - action：同步业务正文，可在当前代使用资源但不能保存其关闭权。
// 返回：保留业务结果。相同门禁裁决用量、停机与选代，老代直到同步正文结束才可退役。
func (s *ConfigRequestStore) useConfigRequest(ctx context.Context, action func(*ConfigReadView, *configRequestGeneration) error) (err error) {
	var state *configRequestState
	var generation *configRequestGeneration
	normal := false
	defer func() {
		if generation != nil {
			defer state.releaseRequest(generation)
		}
		observeConfigRequests(1, normal, err)
	}()
	if ctx == nil || s == nil || s.state == nil || action == nil {
		normal = true
		return ErrConfigRequestsInvalid
	}
	state = s.state
	state.mu.Lock()
	if state.failed {
		state.mu.Unlock()
		normal = true
		return ErrConfigRequestsFailed
	}
	if state.stopped {
		state.mu.Unlock()
		normal = true
		return ErrConfigRequestsClosed
	}
	if state.current.uses >= state.options.Uses {
		state.mu.Unlock()
		normal = true
		return ErrConfigRequestsCapacity
	}
	// 选代与责任登记不可分开；底层Use可能停在context或日志中，旧代仍必须为它保留材料。
	generation = state.current
	generation.uses++
	state.mu.Unlock()
	err = generation.owner.Use(ctx, func(view *ConfigReadView) error {
		return action(view, generation)
	})
	normal = true
	return err
}

// Snapshot 业务作用：观察当前请求代、仍在退役的旧代及真实发布准备责任，不等待日志或业务回调。
// 参数说明: 无。
// 返回：Uses为当前代调用数，RetiringUses为旧代调用数；Preparing占用唯一候选名额，nil或零值视为停止且关闭。
func (s *ConfigRequestStore) Snapshot() ConfigRequestState {
	if s == nil || s.state == nil {
		return ConfigRequestState{
			Stopped: true,
			Closed:  true,
		}
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	result := ConfigRequestState{
		Version:   state.current.version,
		Uses:      state.current.uses,
		UseLimit:  state.options.Uses,
		Preparing: state.preparing,
		Stopped:   state.stopped,
		Closing:   state.closing,
		Closed:    state.closed,
		Failed:    state.failed,
	}
	if state.retiring != nil {
		result.RetiringVersion = state.retiring.version
		result.RetiringUses = state.retiring.uses
	}
	return result
}

// releaseRequest 业务作用：在选代调用及其全部日志真实结束后归还责任，并由当前调用接续可完成的退役。
// 参数说明：
// - generation：本次准入时固定的原代际，不从后来发布的当前代归还名额。
// 返回：原代调用减一；等待者超时仍由最后使用者完成材料清理，不创建后台收尾任务。
func (s *configRequestState) releaseRequest(generation *configRequestGeneration) {
	s.mu.Lock()
	generation.uses--
	s.mu.Unlock()
	s.advanceRetirement()
}

// protectRequests 业务作用：在发布或退役异常后永久撤销新请求与换代资格，保留已有调用的真实责任。
// 参数说明: 无。
// 返回：保护先于诊断输出生效；已有当前代继续由实例持有，宿主通过Close完成整体退役。
func (s *configRequestState) protectRequests() {
	s.mu.Lock()
	s.failed = true
	s.stopped = true
	s.mu.Unlock()
}

// String 业务作用：隐藏发布槽中的配置、目标与材料对象。
// 参数说明: 无。
// 返回：固定类型名称。
func (s ConfigRequestStore) String() string {
	return "napp.ConfigRequestStore"
}

// GoString 业务作用：保持详细格式化中的私有材料保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (s ConfigRequestStore) GoString() string {
	return s.String()
}

// LogValue 业务作用：阻止结构化日志递归展开受管发布槽。
// 参数说明: 无。
// 返回：固定类型文本。
func (s ConfigRequestStore) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
