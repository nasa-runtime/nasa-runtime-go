package cacheable

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"time"
	"unicode/utf8"
)

// LocalSceneConfig 冻结一个类型化场景的硬过期、可选软刷新及失败退避合同。
type LocalSceneConfig struct {
	// ExpireAfter 从本次写入起计时，必须为正且不超过 365 天；读取不续期。
	ExpireAfter time.Duration
	// RefreshAfter 为软刷新阈值；零关闭软刷新，启用时必须小于 ExpireAfter。
	RefreshAfter time.Duration
	// RetryAfter 为刷新失败或容量拒绝后的独立退避；启用刷新时为正且不大于 ExpireAfter。
	RetryAfter time.Duration
}

// LocalResult 区分尚未命中、业务缺失哨兵与含零值的业务结果。
type LocalResult[T any] struct {
	Value T
	// Found 表示业务数据存在；只有 Cached 为 true 时才有缺失哨兵语义。
	Found bool
	// Cached 表示本次在未过期的场景代际中命中，淘汰或硬过期时为 false。
	Cached bool
}

// LocalScene 提供同一场景、类型和 TTL 的借用句柄，不拥有关闭权限。
// 值按 encoding/json 编码存储，每次命中重新解码；自定义 JSON 方法仍由业务保证其语义与有限执行。
type LocalScene[T any] struct {
	owner *localOwnerState
	scene *localSceneState
}

type localEntry struct {
	data      []byte
	found     bool
	expiresAt time.Time
	// nextRefreshAttempt 仅在 owner 锁内读写；不改变正文、成功时间或硬过期点。
	nextRefreshAttempt time.Time
}

// RegisterLocalScene 业务作用：在有限注册表中冻结值类型、TTL 与刷新策略，避免首次读取隐式决定合同。
// 参数说明：
// - owner：显式创建且仍允许准入的本地缓存。
// - name：1..128 字节的有效 UTF-8 原文，不做 trim 或 Unicode 归一化。
// - config：固定的正硬过期期限，不超过 365 天；启用软刷新时还需正刷新阈值及独立失败退避。
// 返回：同名同类型同配置复用注册；冲突、关闭或场景容量不足返回错误，不覆盖已有合同。
func RegisterLocalScene[T any](owner *LocalCache, name string, config LocalSceneConfig) (*LocalScene[T], error) {
	if owner == nil || owner.state == nil {
		return nil, ErrLocalConfig
	}
	if len(name) == 0 || len(name) > 128 || !utf8.ValidString(name) {
		return nil, ErrLocalKey
	}
	if config.ExpireAfter <= 0 || config.ExpireAfter > 365*24*time.Hour {
		return nil, ErrLocalConfig
	}
	if config.RefreshAfter < 0 || config.RefreshAfter >= config.ExpireAfter ||
		(config.RefreshAfter == 0 && config.RetryAfter != 0) ||
		(config.RefreshAfter > 0 && (config.RetryAfter <= 0 || config.RetryAfter > config.ExpireAfter)) {
		return nil, ErrLocalConfig
	}
	s := owner.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrLocalClosed
	}
	typ := reflect.TypeFor[T]()
	scene := s.scenes[name]
	if scene != nil {
		// 同名注册不能修改已经被句柄借用的类型或 TTL，调用点不再依赖运行期类型断言。
		if scene.valueType != typ || scene.config != config {
			return nil, ErrLocalContract
		}
	} else {
		if len(s.scenes) == s.config.MaxScenes {
			return nil, ErrLocalSceneFull
		}
		scene = &localSceneState{
			name:       name,
			valueType:  typ,
			config:     config,
			generation: 1,
		}
		s.scenes[name] = scene
	}
	return &LocalScene[T]{
		owner: s,
		scene: scene,
	}, nil
}

// identity 业务作用：把场景原文、清空代际与业务 key 编成无歧义本地身份。
// 参数说明：
// - generation：当前操作冻结的场景代际。
// - key：业务 key 原文。
// 返回：长度前缀保护场景边界；代际后冒号保护数字与 key 的边界。
func (s *localSceneState) identity(generation uint64, key string) string {
	return strconv.Itoa(len(s.name)) + ":" + s.name + strconv.FormatUint(generation, 10) + ":" + key
}

// Get 业务作用：从纯本地缓存读取未硬过期的场景值，并交付独立 JSON 解码结果。
// 参数说明：
// - ctx：准入及结果交付时复验的预算，自定义解码方法不能被强制中断。
// - key：有界业务 key，空字符串合法。
// 返回：Cached=false 为未命中；Cached=true、Found=false 为业务缺失；失败不交付部分解码值。
func (c *LocalScene[T]) Get(ctx context.Context, key string) (LocalResult[T], error) {
	var result LocalResult[T]
	if c == nil || c.owner == nil || c.scene == nil {
		return result, ErrLocalConfig
	}
	generation, err := c.owner.begin(ctx, c.scene, key)
	if err != nil {
		return result, err
	}
	defer c.owner.release()
	entry := c.owner.lookup(c.scene.identity(generation, key))
	if entry == nil {
		return result, ctx.Err()
	}
	result.Value, result.Found, err = decodeLocalEntry[T](ctx, entry)
	if err != nil {
		return LocalResult[T]{}, err
	}
	result.Cached = true
	return result, nil
}

// Put 业务作用：按场景合同缓存一个业务值或明确缺失哨兵，不连接 Redis。
// 参数说明：
// - ctx：编码前及发布前复验的预算；编码方法真实返回前持续持有操作容量。
// - key：有界业务 key，空字符串合法。
// - value：found=true 时按 JSON 编码的值；编码期间调用方不得并发修改引用数据。
// - found：false 时忽略 value，并保留独立的业务缺失哨兵。
// 返回：true 表示写入收尾时仍保留本项，false 表示缓存策略未保留；失败不发布新值，不保证随后仍命中。
func (c *LocalScene[T]) Put(ctx context.Context, key string, value T, found bool) (bool, error) {
	if c == nil || c.owner == nil || c.scene == nil {
		return false, ErrLocalConfig
	}
	s := c.owner
	generation, err := s.begin(ctx, c.scene, key)
	if err != nil {
		return false, err
	}
	defer s.release()
	var data []byte
	write, err := s.beginWrite(ctx, c.scene, generation, key)
	if err != nil {
		return false, err
	}
	defer s.releaseWrite(write)
	if found {
		data, err = json.Marshal(value)
		if err != nil {
			return false, err
		}
	}
	if len(data) > s.config.MaxValueBytes {
		return false, ErrLocalValue
	}
	entry := &localEntry{
		data:  data,
		found: found,
	}
	return s.publish(ctx, c.scene, generation, entry, write)
}

// publish 业务作用：对手动写入和共享回源应用同一套关闭、代际与容量门禁。
// 参数说明：
// - ctx：编码完成后的发布预算。
// - scene：目标场景的冻结合同。
// - generation：操作准入时取得的场景代际。
// - entry：尚未被读取者借用的独立编码值。
// - write：本执行取得且未被精确失效撤销的写入票据。
// 返回：完成存储准入后报告是否仍保留；拒绝不修改缓存，成功后 entry 可作为独立共享结果。
func (s *localOwnerState) publish(ctx context.Context, scene *localSceneState, generation uint64, entry *localEntry, write *localWrite) (bool, error) {
	identity := write.identity
	cost := max(s.minCost, int64(len(identity))+int64(len(entry.data))+128)
	if cost > s.config.MaxCostBytes {
		return false, ErrLocalValue
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// 编码可能执行用户代码；发布前重新核对关闭、取消、场景代际及精确删除的撤销权。
	if s.closed {
		return false, ErrLocalClosed
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if generation != scene.generation || write.revoked {
		return false, ErrLocalSuperseded
	}
	now := time.Now()
	entry.expiresAt = now.Add(scene.config.ExpireAfter)
	entry.nextRefreshAttempt = now.Add(scene.config.RefreshAfter)
	// Ristretto 原位更新只调整成本而不重新淘汰；先删除并排干，再按新增准入保持成本上界。
	// owner 锁同时串行化全部存储变更，避免 Set 队列丢弃更新后的成本记账。
	s.cache.Del(identity)
	s.cache.Wait()
	queued := s.cache.SetWithTTL(identity, entry, cost, scene.config.ExpireAfter)
	s.cache.Wait()
	current, retained := s.cache.Get(identity)
	return queued && retained && current == entry, nil
}

// Remove 业务作用：删除当前场景中的一个 key，同时撤销该身份已登记写入的回填权。
// 参数说明：
// - ctx：失效调用的准入和执行前预算。
// - key：要删除的业务 key。
// 返回：删除已排干且已登记 Put/loader 不能随后回填时成功；不触及其它场景或终止实际执行。
func (c *LocalScene[T]) Remove(ctx context.Context, key string) error {
	if c == nil || c.owner == nil || c.scene == nil {
		return ErrLocalConfig
	}
	return c.owner.remove(ctx, c.scene, key)
}

// remove 业务作用：为类型化手动删除与广播身份删除保持相同的操作容量和代际边界。
// 参数说明：
// - ctx：失效调用预算。
// - scene：当前 owner 已登记的场景。
// - key：业务 key 原文。
// 返回：本地删除及队列收尾完成时成功；已登记写入失去回填权，但保持真实执行责任。
func (s *localOwnerState) remove(ctx context.Context, scene *localSceneState, key string) error {
	_, err := s.begin(ctx, scene, key)
	if err != nil {
		return err
	}
	defer s.release()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	// 使用锁内当前代际；并发 Clear 后仍必须撤下删除裁决时的副本，不能只操作已退役代际。
	identity := scene.identity(scene.generation, key)
	s.revokeWrites(identity)
	s.cache.Del(identity)
	s.cache.Wait()
	return nil
}

// Clear 业务作用：推进场景代际，使后续读取不再命中旧条目并拒绝此前尚未发布的 Put。
// 参数说明：
// - ctx：清空操作的准入与发布前预算。
// 返回：代际推进后成功；已准入读取可完成，旧条目按原 TTL/淘汰回收，不修改其它场景。
func (c *LocalScene[T]) Clear(ctx context.Context) error {
	if c == nil || c.owner == nil || c.scene == nil {
		return ErrLocalConfig
	}
	s := c.owner
	if _, err := s.begin(ctx, c.scene, ""); err != nil {
		return err
	}
	defer s.release()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.scene.generation == math.MaxUint64 {
		// 代际不能回绕，避免极早的旧条目重新成为当前值。
		return ErrLocalGeneration
	}
	c.scene.generation++
	return nil
}
