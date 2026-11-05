package cacheable

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/redis/go-redis/v9"
)

var ErrCacheRuntimeConfig = errors.New("cache runtime configuration invalid")

var ErrCacheLayerAssigned = errors.New("cache layer already assigned to a runtime")

// CacheRuntimeConfig 分别约束本地存储与远端共享加载，两层预算不互相替代。
type CacheRuntimeConfig struct {
	Local LocalCacheConfig
	L2    CacheLayerConfig
}

// CacheRuntime 拥有本地缓存及 L2 执行器，借用宿主 Redis；复制句柄共享所有权和关闭状态。
type CacheRuntime struct {
	state *cacheRuntimeState
}

type cacheRuntimeState struct {
	local   *LocalCache
	layer   *CacheLayer
	stop    sync.Once
	stopped atomic.Bool
	drained atomic.Bool
	done    chan struct{}
	onDrain func(*cacheRuntimeState)
}

// CacheRuntimeSnapshot 分别观察两层责任，只有 Drained 证明整个实例已退出。
type CacheRuntimeSnapshot struct {
	Stopped bool
	Drained bool
	Local   LocalCacheSnapshot
	L2      CacheLayerSnapshot
}

// CacheScene 是固定类型和本地 TTL 的两层读取入口，不拥有关闭权限。
// Redis 使用完整 key，不含 scene 前缀；跨场景共用 key 时须保持同一业务值合同。
type CacheScene[T any] struct {
	runtime *cacheRuntimeState
	local   *LocalScene[T]
}

// DefaultCacheRuntimeConfig 业务作用：组合本地存储与 L2 的有限默认合同。
// 参数说明：无。
// 返回：各层独立默认配置，不读取环境、不安装全局缓存。
func DefaultCacheRuntimeConfig() CacheRuntimeConfig {
	return CacheRuntimeConfig{
		Local: DefaultLocalCacheConfig(),
		L2:    DefaultCacheLayerConfig(),
	}
}

// NewCacheRuntime 业务作用：在业务开放前建立唯一拥有两层缓存责任的实例。
// 参数说明：
// - client：宿主创建并在实例真实排干后关闭的 Redis 来源。
// - config：本地容量与 L2 执行配置，各字段按对应 owner 的合同验证。
// 返回：构造成功后可注册场景；失败回收已创建部分，不访问 Redis、不安装全局来源。
func NewCacheRuntime(client redis.Cmdable, config CacheRuntimeConfig) (*CacheRuntime, error) {
	layer, err := TryNewCacheLayer(client, config.L2)
	if err != nil {
		return nil, err
	}
	runtime, err := newCacheRuntimeFromLayer(layer, config.Local)
	if err != nil {
		// 本地层未建立就不能交付半个实例；L2 尚未受理工作，回收它的独立生命周期。
		_ = layer.Close(context.Background())
		return nil, err
	}
	return runtime, nil
}

// newCacheRuntimeFromLayer 业务作用：把尚未移交的 L2 与本地缓存组合为唯一关闭责任。
// 参数说明：
// - layer：构造成功的独立 L2；成功后调用方不能再独立关闭或移交它。
// - config：新建本地层的容量合同。
// 返回：成功取得两层所有权；失败恢复 L2 的可移交状态，由调用方保留原责任。
func newCacheRuntimeFromLayer(layer *CacheLayer, config LocalCacheConfig) (*CacheRuntime, error) {
	if layer == nil || layer.owner == nil || layer.backend == nil {
		return nil, ErrCacheRuntimeConfig
	}
	state := layer.owner.state
	state.mu.Lock()
	if state.closed {
		state.mu.Unlock()
		return nil, ErrCacheLayerClosed
	}
	if layer.backend.runtimeAssigned {
		state.mu.Unlock()
		return nil, ErrCacheLayerAssigned
	}
	layer.backend.runtimeAssigned = true
	state.mu.Unlock()
	local, err := NewLocalCache(config)
	if err != nil {
		// 本地层未交付，解除移交标记，使仍拥有 L2 的调用方可以调整配置后重新构造。
		state.mu.Lock()
		layer.backend.runtimeAssigned = false
		state.mu.Unlock()
		return nil, err
	}
	return &CacheRuntime{
		state: &cacheRuntimeState{
			local: local,
			layer: layer,
			done:  make(chan struct{}),
		},
	}, nil
}

// RegisterCacheScene 业务作用：为两层读取冻结本地类型、硬过期、软刷新和失败退避策略。
// 参数说明：
// - owner：已构造且仍允许注册的两层实例。
// - name：1..128 字节有效 UTF-8 的场景原文，不进行归一化。
// - config：本地 TTL 与刷新策略，使用 LocalSceneConfig 的范围和冲突规则。
// 返回：同名同类型同配置复用注册；冲突或容量不足拒绝，不改变现有场景。
func RegisterCacheScene[T any](owner *CacheRuntime, name string, config LocalSceneConfig) (*CacheScene[T], error) {
	if owner == nil || owner.state == nil {
		return nil, ErrCacheRuntimeConfig
	}
	local, err := RegisterLocalScene[T](owner.state.local, name, config)
	if err != nil {
		return nil, err
	}
	return &CacheScene[T]{
		runtime: owner.state,
		local:   local,
	}, nil
}

// GetOrLoad 业务作用：从本地层读取独立值，缺失时经共享 L2 回源，可用旧值进入刷新窗时异步更新。
// 参数说明：
// - ctx：当前读取者的等待与交付期限，不成为两层共享执行的寿命。
// - key：完整 Redis key，同时作为本地场景 key，受两层身份上限约束。
// - loader：同步业务回源，返回值可 JSON 编解码，不能依赖短命事务或派生未等待工作。
// 返回：调用方独立的解码值；容量、取消、回源、编码或解码失败返回错误。
func (c *CacheScene[T]) GetOrLoad(ctx context.Context, key string, loader func(context.Context) (T, error)) (T, error) {
	return c.GetRefresh(ctx, key, false, loader)
}

// GetRefresh 业务作用：按冻结的刷新合同协调本地触发者和跟随者，经 L2 取得更新后的本层副本。
// 参数说明：
// - ctx：本调用等待预算。
// - key：完整 Redis key，跨 scene 共用时必须表达同一业务和授权语义。
// - syncReload：启用软刷新时只有抢到刷新权的调用同步等待，其它刷新窗读者返回旧值。
// - loader：L2 缺失或读取故障时执行的业务回源，使用 L2 owner 的固定 context。
// 返回：独立解码值；没有软刷新时按普通硬过期读取。L2 命中不证明重新访问过数据源。
func (c *CacheScene[T]) GetRefresh(ctx context.Context, key string, syncReload bool, loader func(context.Context) (T, error)) (T, error) {
	var zero T
	if c == nil || c.runtime == nil || c.local == nil || loader == nil {
		return zero, ErrCacheRuntimeConfig
	}
	load := func(ctx context.Context) (T, bool, error) {
		body, err := c.runtime.layer.GetOrLoad(ctx, key, func(ctx context.Context) ([]byte, error) {
			value, err := loader(ctx)
			if err != nil {
				return nil, err
			}
			return json.Marshal(value)
		})
		if err != nil {
			return zero, false, err
		}
		var value T
		if err := json.Unmarshal(body, &value); err != nil {
			return zero, false, err
		}
		return value, true, nil
	}
	if c.local.scene.config.RefreshAfter == 0 {
		value, _, err := c.local.GetOrLoad(ctx, key, load)
		return value, err
	}
	value, _, err := c.local.GetRefresh(ctx, key, syncReload, load)
	return value, err
}

// Invalidate 业务作用：先撤下本实例全部场景中同 key 的本地副本，再删除共享 Redis key。
// 参数说明：
// - ctx：本次两层删除的调用预算。
// - key：完整 Redis key 和本地 key。
// 返回：两层操作均确认才成功；本地撤销原写入回填权，部分失败不回滚删除，不自动广播或阻止 L2 迟到写入。
func (c *CacheScene[T]) Invalidate(ctx context.Context, key string) error {
	if c == nil || c.runtime == nil || c.local == nil {
		return ErrCacheRuntimeConfig
	}
	if err := c.runtime.local.state.removeSharedKey(ctx, key); err != nil {
		return err
	}
	return c.runtime.layer.Delete(ctx, key)
}

// ApplyInvalidation 业务作用：按广播中的物理 key 撤下本实例所有场景别名，不形成广播循环。
// 参数说明：
// - ctx：本次失效的准入预算。
// - message：scene/key 身份；发送方 scene 不要求在接收方注册，key 保持原文。
// 返回：合法身份有界删除同 key 副本并撤销本地原写入权；非法身份拒绝，不新增场景、不删除 L2、不重新发布。
func (c *CacheRuntime) ApplyInvalidation(ctx context.Context, message InvalidationMessage) error {
	if c == nil || c.state == nil {
		return ErrCacheRuntimeConfig
	}
	if !validInvalidationIdentity(message) {
		return ErrInvalidationMessage
	}
	return c.state.local.state.removeSharedKey(ctx, message.Key)
}

// StopAdmission 业务作用：先停止上层场景准入，再撤销 L2 新工作并保留两层实际收尾责任。
// 参数说明：无。
// 返回：幂等启动持续排干，不等待；正在执行的用户编码、回源和驱动操作仍须真实退出。
func (c *CacheRuntime) StopAdmission() {
	if c == nil || c.state == nil {
		return
	}
	s := c.state
	s.stop.Do(func() {
		// 上层先撤准入，避免下层关闭后仍新增使用者；发出取消不等于依赖已经退出。
		s.stopped.Store(true)
		s.local.StopAdmission()
		s.layer.StopAdmission()
		go s.drain()
	})
}

// drain 业务作用：持续等待上层存储关闭和可能独立存活的 L2 工作，最后公布整个实例退出。
// 参数说明：无。
// 返回：关闭 done 前两层实际责任均结束；不受某次 Wait 的超时影响，也不关闭宿主 Redis。
func (s *cacheRuntimeState) drain() {
	_ = s.local.Wait(context.Background())
	// L1 等待取消可早于 L2 loader 退出，必须另等 L2，不能把上层关闭作为完整排干证明。
	_ = s.layer.Wait(context.Background())
	s.drained.Store(true)
	if s.onDrain != nil {
		// 先解除本实例的全局槽位，再发布完成，成功 Wait 后可以直接装配下一实例。
		s.onDrain(s)
	}
	close(s.done)
}

// Wait 业务作用：观察已经停止的两层实例是否真正结束全部依赖责任。
// 参数说明：
// - ctx：本次等待期限，取消后可重复观察。
// 返回：真实排干返回 nil；零实例、空 context 或本次等待耗尽返回错误，不释放仍在运行的责任。
func (c *CacheRuntime) Wait(ctx context.Context) error {
	if c == nil || c.state == nil {
		return ErrCacheRuntimeConfig
	}
	if ctx == nil {
		return ErrLocalContext
	}
	select {
	case <-c.state.done:
		return nil
	default:
	}
	select {
	case <-c.state.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 业务作用：停止两层缓存并等待同一份持续排干责任。
// 参数说明：
// - ctx：本次观察期限，禁止在本实例 loader 或 JSON 回调内同步等待自身关闭。
// 返回：实际排干后成功；超时后可以重复 Close，复制句柄不会关闭其它实例。
func (c *CacheRuntime) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrLocalContext
	}
	c.StopAdmission()
	return c.Wait(ctx)
}

// Snapshot 业务作用：分别观察本地与 L2 的容量和整体关闭进展。
// 参数说明：无。
// 返回：各层独立采集的快照；Drained 为整个实例真实退出证据，零句柄视作已停止且无责任。
func (c *CacheRuntime) Snapshot() CacheRuntimeSnapshot {
	if c == nil || c.state == nil {
		return CacheRuntimeSnapshot{
			Stopped: true,
			Drained: true,
		}
	}
	s := c.state
	return CacheRuntimeSnapshot{
		Stopped: s.stopped.Load(),
		Drained: s.drained.Load(),
		Local:   s.local.Snapshot(),
		L2:      s.layer.Snapshot(),
	}
}
