package naidempotency

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

// MemoryConfig限制实际保留及并行操作，不自动过期、淘汰或重放业务。
type MemoryConfig struct {
	MaxRecords       int
	MaxBytes         int64
	MaxOperations    int
	MaxResponseBytes int
	AllowedHeaders   []string
}

type MemorySnapshot struct {
	Records          int
	InFlight         int
	Completed        int
	RetainedBytes    int64
	ActiveOperations int64
}

// InMemoryIdempotencyStore的值副本共享同一有界状态；重启丢失全部记录，不能原子提交业务数据库。
type InMemoryIdempotencyStore struct {
	state *memoryState
}

type memoryState struct {
	mu       sync.Mutex
	config   MemoryConfig
	headers  map[string]struct{}
	records  map[IdempotencyKey]memoryRecord
	bytes    int64
	inflight int
	active   atomic.Int64
	faults   [5]nalog.EventGate
}

type memoryRecord struct {
	fingerprint RequestFingerprint
	lease       ExecutionLease
	completed   bool
	response    StoredResponse
	bytes       int64
}

// NewInMemoryIdempotencyStore 业务作用：冻结有限容量和响应白名单，创建不承担持久承诺的进程内状态机。
// 参数说明：
// - config：记录1至16384、逻辑保留字节1至256MiB、并行操作1至1024、正文0至1MiB以及最多32项小写header白名单。
// 返回：独立空存储；非法配置返回ErrInvalid，不启动后台任务或安装全局实例。
func NewInMemoryIdempotencyStore(config MemoryConfig) (*InMemoryIdempotencyStore, error) {
	if config.MaxRecords < 1 || config.MaxRecords > 16384 || config.MaxBytes < 1 || config.MaxBytes > 256<<20 || config.MaxOperations < 1 || config.MaxOperations > 1024 || config.MaxResponseBytes < 0 || config.MaxResponseBytes > MaxBodyBytes || len(config.AllowedHeaders) > MaxHeaders {
		observeInvalidConfiguration()
		return nil, ErrInvalid
	}
	headers := make(map[string]struct{}, len(config.AllowedHeaders))
	for _, name := range config.AllowedHeaders {
		if !validHeaderName(name) || forbiddenHeader(name) {
			observeInvalidConfiguration()
			return nil, ErrInvalid
		}
		if _, duplicate := headers[name]; duplicate {
			observeInvalidConfiguration()
			return nil, ErrInvalid
		}
		headers[strings.Clone(name)] = struct{}{}
	}
	// 不保留调用方slice或其大底层字符串，白名单只通过私有map使用。
	config.AllowedHeaders = nil
	store := &InMemoryIdempotencyStore{state: &memoryState{
		config:  config,
		headers: headers,
		records: make(map[IdempotencyKey]memoryRecord),
	}}
	observeValidConfiguration()
	idempotencyLogger.Info("in-memory idempotency store created", "operation", "create", "max_records", config.MaxRecords, "max_bytes", config.MaxBytes, "max_operations", config.MaxOperations)
	return store, nil
}

// keySize 业务作用：限制精确四段身份保留量，不改变跨语言业务身份或引入分隔符碰撞。
// 参数说明：
// - key：原请求命名空间；空字段是否可用由业务授权层决定。
// 返回：记录固定计费128加身份字节；单段超过1024字节拒绝，不接管输入。
func keySize(key IdempotencyKey) (int64, error) {
	if len(key.Tenant) > MaxIdentityBytes || len(key.Subject) > MaxIdentityBytes || len(key.RouteID) > MaxIdentityBytes || len(key.ClientKey) > MaxIdentityBytes {
		return 0, ErrInvalid
	}
	return int64(128 + len(key.Tenant) + len(key.Subject) + len(key.RouteID) + len(key.ClientKey)), nil
}

// enter 业务作用：为本次实际操作及最终日志预留有限槽位，避免内部无界等待者。
// 参数说明：
// - ctx：调用者存储操作期限。
// - key：需要验证的命名空间。
// 返回：共享状态和固定身份计费；成功后调用方必须在全部日志退出后归还槽位。
func (s *InMemoryIdempotencyStore) enter(ctx context.Context, key IdempotencyKey) (*memoryState, int64, error) {
	if s == nil || s.state == nil || ctx == nil {
		return nil, 0, ErrInvalid
	}
	state := s.state
	size, err := keySize(key)
	if err != nil {
		state.observe(err)
		return nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	for {
		active := state.active.Load()
		if active >= int64(state.config.MaxOperations) {
			state.observe(ErrCapacity)
			return nil, 0, ErrCapacity
		}
		if state.active.CompareAndSwap(active, active+1) {
			return state, size, nil
		}
	}
}

// Begin 业务作用：原子取得在途记录或读取已确定裁决，不因容量压力淘汰正在执行或完成的记录。
// 参数说明：
// - ctx：本次存储操作期限，进入锁后再次检查。
// - key：精确四段命名空间。
// - fingerprint：请求等价类摘要。
// - lease：本次独立随机令牌；只有首次裁决才接管该令牌。
// 返回：四种明确业务裁决；容量或参数错误不授予业务资格，提交后的日志异常不撤销占位。
func (s *InMemoryIdempotencyStore) Begin(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (outcome IdempotencyOutcome, err error) {
	state, size, err := s.enter(ctx, key)
	if err != nil {
		return IdempotencyOutcome{}, err
	}
	defer state.active.Add(-1)
	defer func() {
		state.observe(err)
		state.observeOutcome(outcome.Kind)
	}()
	state.mu.Lock()
	defer state.mu.Unlock()
	// 取消只决定尚未线性化的操作；记录发布后不把日志期间取消伪装成未取得资格。
	if err := ctx.Err(); err != nil {
		return IdempotencyOutcome{}, err
	}
	if record, exists := state.records[key]; exists {
		if record.fingerprint != fingerprint {
			return IdempotencyOutcome{Kind: FingerprintConflict}, nil
		}
		if record.completed {
			return IdempotencyOutcome{
				Kind:     Replay,
				Response: cloneResponse(record.response),
			}, nil
		}
		return IdempotencyOutcome{Kind: ConcurrentInFlight}, nil
	}
	if len(state.records) >= state.config.MaxRecords || size > state.config.MaxBytes-state.bytes {
		return IdempotencyOutcome{}, ErrCapacity
	}
	ownedKey := IdempotencyKey{
		Tenant:    strings.Clone(key.Tenant),
		Subject:   strings.Clone(key.Subject),
		RouteID:   strings.Clone(key.RouteID),
		ClientKey: strings.Clone(key.ClientKey),
	}
	state.records[ownedKey] = memoryRecord{
		fingerprint: fingerprint,
		lease:       lease,
		bytes:       size,
	}
	state.bytes += size
	state.inflight++
	return IdempotencyOutcome{Kind: FirstExecution}, nil
}

// Complete 业务作用：复验原租约后原子发布独立响应副本，失败保留原在途责任供显式处理。
// 参数说明：
// - ctx：存储操作期限，不续期业务期限。
// - key：原命名空间。
// - fingerprint：原指纹。
// - lease：原租约，旧所有者不可覆盖新占位。
// - response：受大小、状态码和显式header白名单约束的响应。
// 返回：所有权匹配且保留预算足够时true；不匹配false，错误不改变占位或自动重执行业务。
func (s *InMemoryIdempotencyStore) Complete(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease, response StoredResponse) (owned bool, err error) {
	state, _, err := s.enter(ctx, key)
	if err != nil {
		return false, err
	}
	defer state.active.Add(-1)
	defer func() {
		state.observe(err)
		if err == nil {
			state.observeOwnership(owned, "complete")
		}
	}()
	size, err := state.responseSize(response)
	if err != nil {
		return false, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	record, exists := state.records[key]
	// 只有原指纹和原令牌共同匹配才可发布完成，避免迟到请求越权覆盖。
	if !exists || record.completed || record.fingerprint != fingerprint || record.lease != lease {
		return false, nil
	}
	if size > state.config.MaxBytes-state.bytes {
		return false, ErrCapacity
	}
	record.response = cloneResponse(response)
	record.completed = true
	record.lease = ExecutionLease{}
	record.bytes += size
	state.records[key] = record
	state.bytes += size
	state.inflight--
	return true, nil
}

// Abort 业务作用：仅撤销本租约的在途记录并返还容量，不把业务取消当作副作用已退出。
// 参数说明：
// - ctx：本次存储期限。
// - key：原命名空间。
// - fingerprint：原请求指纹。
// - lease：原执行令牌。
// 返回：匹配且删除时true，其它false；完成记录永不由Abort删除，宿主须先确认实际业务收敛。
func (s *InMemoryIdempotencyStore) Abort(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (owned bool, err error) {
	state, _, err := s.enter(ctx, key)
	if err != nil {
		return false, err
	}
	defer state.active.Add(-1)
	defer func() {
		state.observe(err)
		if err == nil {
			state.observeOwnership(owned, "abort")
		}
	}()
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	record, exists := state.records[key]
	// 指纹、令牌和在途态缺一不可；禁止旧请求撤下新请求或持久完成证据。
	if !exists || record.completed || record.fingerprint != fingerprint || record.lease != lease {
		return false, nil
	}
	delete(state.records, key)
	state.bytes -= record.bytes
	state.inflight--
	return true, nil
}

// Snapshot 业务作用：交付有限容量诊断，不暴露命名空间、指纹、令牌或响应。
// 参数说明: 无。
// 返回：记录及字节在同一锁下读取，活跃操作独立采样；无效存储返回全零，不授予执行资格。
func (s *InMemoryIdempotencyStore) Snapshot() MemorySnapshot {
	if s == nil || s.state == nil {
		return MemorySnapshot{}
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return MemorySnapshot{
		Records:          len(state.records),
		InFlight:         state.inflight,
		Completed:        len(state.records) - state.inflight,
		RetainedBytes:    state.bytes,
		ActiveOperations: state.active.Load(),
	}
}

// String 业务作用：避免默认诊断格式展开存储中的业务身份和响应材料。
// 参数说明: 无。
// 返回：固定存储类型摘要。
func (s InMemoryIdempotencyStore) String() string {
	return "naidempotency.InMemoryIdempotencyStore"
}

// GoString 业务作用：保持详细格式化同样不展开私有记录。
// 参数说明: 无。
// 返回：固定安全摘要。
func (s InMemoryIdempotencyStore) GoString() string {
	return s.String()
}
