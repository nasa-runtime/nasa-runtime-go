package nafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
)

const DefaultSource = "default"

var (
	ErrSource        = errors.New("Kafka source is not configured")
	ErrSourceClaimed = errors.New("Kafka source lifecycle has already been claimed")
)

// Sources 管理一个固定 Kafka 来源目录和所有底层来源的统一关闭。
type Sources struct {
	state *sourcesState
}

type sourcesState struct {
	sources map[string]*Source
	names   []string
	closing atomic.Bool
	done    chan struct{}
}

// SourceHandle 提供绑定到唯一来源的业务发布能力，关闭由目录持有。
type SourceHandle struct {
	source        *Source
	readOnlyAdmin bool
}

// SourcesSnapshot 列出按名称排序的各独立 Kafka 来源及共同关闭进度。
type SourcesSnapshot struct {
	Sources []SourceSnapshot
	Closing bool
	Closed  bool
}

// NewSources 业务作用：按稳定名称装配完整的 Kafka 来源目录，每个名称绑定自己的 broker、主题和 lane。
// 参数说明：
// - configs：名称为权威键的来源配置表；显式 Producer.Name 必须与键一致。
// 返回：完整目录或初始化错误；失败前构造的资源实际关闭后返回。
func NewSources(configs map[string]SourceConfig) (*Sources, error) {
	if len(configs) == 0 || len(configs) > 64 {
		return nil, ErrConfig
	}
	names := make([]string, 0, len(configs))
	for name := range configs {
		if !kafkaIdentity(name, 64) {
			return nil, fmt.Errorf("%w: source name", ErrConfig)
		}
		names = append(names, name)
	}
	slices.Sort(names)
	plans := make([]sourcePlan, 0, len(names))
	for _, name := range names {
		config := configs[name]
		if config.Producer.Name != "" && config.Producer.Name != name {
			return nil, fmt.Errorf("%w: source name does not match its key", ErrConfig)
		}
		config.Producer.Name = name
		plan, err := planSource(config)
		if err != nil {
			return nil, fmt.Errorf("Kafka source %q: %w", name, err)
		}
		plans = append(plans, plan)
	}
	state := &sourcesState{
		sources: make(map[string]*Source, len(plans)),
		names:   names,
		done:    make(chan struct{}),
	}
	// 所有来源在发布目录前完整核对。任一物理构造失败都要回收此前构造的来源，避免留下半张业务路由表。
	for _, plan := range plans {
		source, err := newSource(plan, &state.closing)
		if err != nil {
			state.closing.Store(true)
			state.closeSources()
			return nil, fmt.Errorf("Kafka source %q: %w", plan.name, err)
		}
		state.sources[plan.name] = source
	}
	return &Sources{state: state}, nil
}

// Source 业务作用：绑定业务句柄到精确配置的来源，防止同名主题在不同集群之间误用。
// 参数说明：
// - name：目录中声明的来源名称。
// 返回：该来源的业务句柄；来源不存在时返回 ErrSource，来源或目录停止准入时返回 ErrClosed。
func (r *Sources) Source(name string) (*SourceHandle, error) {
	source, err := r.lookupSource(name)
	if err != nil {
		return nil, err
	}
	return &SourceHandle{source: source}, nil
}

// ClaimSource 业务作用：将指定命名来源的运行及单独关闭权交给一个子组件，复用原客户端及主题范围。
// 参数说明：
// - name：目录中已经声明且仍开放的精确来源名称。
// 返回：唯一可关闭的来源所有权。重复移交、已停机或缺失时拒绝，目录关停仍等待该来源实际退出。
func (r *Sources) ClaimSource(name string) (*Source, error) {
	source, err := r.lookupSource(name)
	if err != nil {
		return nil, err
	}
	// 对同一原客户端只授予一次下游关闭权，避免两个独立子组件相互撤销业务。
	if !source.state.ownerClaimed.CompareAndSwap(false, true) {
		return nil, ErrSourceClaimed
	}
	if source.state.admission.Load() {
		// 如果目录已停止，迟到的移交不能取得连接和消费启动资格。
		return nil, ErrClosed
	}
	return source, nil
}

// lookupSource 业务作用：在精确目录内识别尚有准入权的物理来源。
// 参数说明：
// - name：要核对的原名称，不做自动替换。
// 返回：原来源，或目录、来源退役和名称不存在的对应错误。
func (r *Sources) lookupSource(name string) (*Source, error) {
	if r == nil || r.state == nil || r.state.closing.Load() {
		return nil, ErrClosed
	}
	source, ok := r.state.sources[name]
	if !ok {
		return nil, ErrSource
	}
	if source.state.admission.Load() {
		// 已由子组件单独关闭的名称仍保留状态记录，但不能再签发业务句柄。
		return nil, ErrClosed
	}
	return source, nil
}

// Default 业务作用：取得显式声明为 default 的 Kafka 来源。
// 参数说明: 无。
// 返回：绑定该名称的句柄；没有此条目时返回 ErrSource。
func (r *Sources) Default() (*SourceHandle, error) {
	return r.Source(DefaultSource)
}

// Lane 业务作用：从已绑定的 Kafka 来源取得生产 lane，并遵守所属目录的停止准入信号。
// 参数说明：
// - name：该来源下的 DefaultLane 或具名 lane。
// 返回：与原来源共享的句柄；未知 lane 或目录已停止准入时拒绝。
func (h *SourceHandle) Lane(name string) (*ProducerLane, error) {
	if h == nil || h.source == nil || h.source.state.admission.Load() {
		return nil, ErrClosed
	}
	return h.source.Lane(name)
}

// Snapshot 业务作用：从已绑定的业务句柄观察原来源的投递和实际关闭状态。
// 参数说明: 无。
// 返回：源和 lane 的脱敏状态；空句柄返回零值。
func (h *SourceHandle) Snapshot() SourceSnapshot {
	if h == nil {
		return SourceSnapshot{}
	}
	return h.source.Snapshot()
}

// Snapshot 业务作用：观察整个 Kafka 目录及各来源的独立状态。
// 参数说明: 无。
// 返回：名称有序的来源状态及共同关闭进度。
func (r *Sources) Snapshot() SourcesSnapshot {
	if r == nil || r.state == nil {
		return SourcesSnapshot{}
	}
	state := r.state
	snapshot := SourcesSnapshot{
		Sources: make([]SourceSnapshot, 0, len(state.names)),
		Closing: state.closing.Load(),
	}
	select {
	case <-state.done:
		snapshot.Closing = true
		snapshot.Closed = true
	default:
	}
	for _, name := range state.names {
		snapshot.Sources = append(snapshot.Sources, state.sources[name].Snapshot())
	}
	return snapshot
}

// Close 业务作用：共同撤销所有来源的写入准入并等待真实投递和 Kafka 客户端排干。
// 参数说明：
// - ctx：本调用的等待范围；超时后仍可接续等待同一次关闭。
// 返回：所有来源已关闭后返回 nil，否则返回上下文错误。
func (r *Sources) Close(ctx context.Context) error {
	if r == nil || r.state == nil {
		return ErrClosed
	}
	if ctx == nil {
		return ErrConfig
	}
	r.StopAdmission()
	return waitDone(ctx, r.state.done)
}

// StopAdmission 业务作用：不可逆地撤销目录及已借出 Kafka 句柄的新准入，启动实际排干。
// 参数说明: 无。
// 返回：不等待原生资源退出，重复调用共享同一关闭过程。
func (r *Sources) StopAdmission() {
	if r == nil || r.state == nil {
		return
	}
	state := r.state
	if state.closing.CompareAndSwap(false, true) {
		// 用同一原子门禁同时撤销所有既有句柄的准入，随后才分派各来源的实际关闭。
		go state.closeSources()
	}
}

// closeSources 业务作用：并行启动已装配来源的真实关闭，并汇聚每个来源的完成信号。
// 参数说明: 无。
// 返回：无返回值。全部来源与 lane 真实退出后才发布目录关闭状态。
func (s *sourcesState) closeSources() {
	for _, source := range s.sources {
		source.state.startClose()
	}
	for _, source := range s.sources {
		<-source.state.done
	}
	close(s.done)
}
