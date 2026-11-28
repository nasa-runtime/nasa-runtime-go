package naidempotency

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"nasa/nalog"
)

var (
	ErrRedisBackend = errors.New("naidempotency: Redis operation unconfirmed")
	ErrRedisCorrupt = errors.New("naidempotency: corrupt Redis record")
)

type RedisConfig struct {
	Client           *redis.Client
	ClusterClient    *redis.ClusterClient
	InFlightTTL      time.Duration
	CompletedTTL     time.Duration
	MaxOperations    int
	MaxResponseBytes int
	AllowedHeaders   []string
}

// RedisIdempotencyStore 借用原 Redis 客户端。单节点及 Cluster 都在明确的物理主节点执行有 TTL 的占位与重放。
type RedisIdempotencyStore struct {
	state *redisState
}

type redisState struct {
	client      *redis.Client
	cluster     *redis.ClusterClient
	inflightMS  int64
	completedMS int64
	limit       int
	bodyLimit   int
	headers     map[string]struct{}
	active      atomic.Int64
	faults      [5]nalog.EventGate
}

// NewRedisIdempotencyStore 业务作用：冻结重放策略、正TTL和实际操作容量，不探测连接或接管宿主客户端。
// 参数说明：
// - config：单节点或 Cluster 客户端二选一，至少 1ms 的两档 TTL、并行 1 至 1024、正文 0 至 1MiB 及 header 白名单，实际节点关闭命令重试并启用上下文 I/O 期限。
// 返回：共享有界状态的轻量store；无效输入拒绝，不安装全局实例或启动后台任务，不与SQL原子提交。
func NewRedisIdempotencyStore(config RedisConfig) (*RedisIdempotencyStore, error) {
	if !validRedisTransport(config.Client, config.ClusterClient) || config.InFlightTTL < time.Millisecond || config.CompletedTTL < time.Millisecond || config.MaxOperations < 1 || config.MaxOperations > 1024 || config.MaxResponseBytes < 0 || config.MaxResponseBytes > MaxBodyBytes {
		observeInvalidConfiguration()
		return nil, ErrInvalid
	}
	headers, err := freezeHeaders(config.AllowedHeaders)
	if err != nil {
		observeInvalidConfiguration()
		return nil, err
	}
	store := &RedisIdempotencyStore{state: &redisState{
		client:      config.Client,
		cluster:     config.ClusterClient,
		inflightMS:  config.InFlightTTL.Milliseconds(),
		completedMS: config.CompletedTTL.Milliseconds(),
		limit:       config.MaxOperations,
		bodyLimit:   config.MaxResponseBytes,
		headers:     headers,
	}}
	observeValidConfiguration()
	idempotencyLogger.Info("Redis idempotency store prepared", "operation", "redis_prepared", "max_operations", config.MaxOperations)
	return store, nil
}

// validRedisClient 业务作用：拒绝空客户端和会隐藏重放或无界I/O的选项，不改变宿主共享连接配置。
// 参数说明：
// - client：已经构造的单节点客户端，Options只能读取，运行期间不得由宿主修改。
// 返回：已规范化MaxRetries为0、context期限启用且拨号读写期限为正时true；零值内部状态也拒绝。
func validRedisClient(client *redis.Client) (valid bool) {
	if client == nil {
		return false
	}
	defer func() {
		if recover() != nil {
			valid = false
		}
	}()
	options := client.Options()
	return options != nil && options.MaxRetries == 0 && options.ContextTimeoutEnabled && options.DialTimeout > 0 && options.ReadTimeout > 0 && options.WriteTimeout > 0
}

// run 业务作用：把实际Redis调用、有界解码及最终日志计入同一有限名额，不在失败后自动重试或释放远端占位。
// 参数说明：
// - ctx：本次总期限，调用者离开不代表远端未执行。
// - action：同步完成全部原始命令和解码的内部动作。
// - completed：成功后报告固定业务裁决的内部动作，可为nil。
// 返回：真实调用结果；已发送错误保留未确认分类，取消不擦除或重放远端记录。
func (s *redisState) run(ctx context.Context, action func() error, completed func()) (err error) {
	err = ErrRedisBackend
	accepted := false
	defer func() {
		if accepted {
			// 日志退出前不能归还操作名额，panic或Goexit也沿原调用栈释放本地责任。
			defer s.active.Add(-1)
		}
		s.observe(ctx, err)
		if err == nil && completed != nil {
			completed()
		}
	}()
	if ctx == nil || !validRedisTransport(s.client, s.cluster) {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		active := s.active.Load()
		if active >= int64(s.limit) {
			return ErrCapacity
		}
		if s.active.CompareAndSwap(active, active+1) {
			accepted = true
			break
		}
	}
	if err := action(); err != nil {
		return &storeFailure{
			kind:  ErrRedisBackend,
			cause: err,
		}
	}
	return nil
}

// Begin 业务作用：用原始SET NX PX竞争首次执行，已存在时以原子有界读取裁决，不从指纹相同推导新执行权。
// 参数说明：
// - ctx：覆盖SET、读取和观察的原请求总期限。
// - key：四段原始业务身份，不套用客户端namespace。
// - fingerprint：请求等价类摘要。
// - lease：本次独立生成的执行令牌。
// 返回：明确首次、在途、冲突或重放；SET与读取之间过期保守在途，任何未确认错误交付零裁决。
func (s *RedisIdempotencyStore) Begin(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (IdempotencyOutcome, error) {
	if s == nil || s.state == nil {
		return IdempotencyOutcome{}, ErrInvalid
	}
	var outcome IdempotencyOutcome
	err := s.state.run(ctx, func() error {
		name, err := RedisKey(key)
		if err != nil {
			return err
		}
		claimed, err := s.state.command(ctx, name, "SET", name, encodeRedisInFlight(fingerprint, lease), "NX", "PX", s.state.inflightMS)
		if err != nil && err != redis.Nil {
			return err
		}
		if err == nil && claimed != nil {
			if claimed != "OK" {
				return ErrRedisCorrupt
			}
			outcome.Kind = FirstExecution
			return nil
		}
		// STRLEN与GET在同一脚本内裁决，不能让两个命令之间的换值绕过读取字节上限。
		limit := 39 + maxStoredHeadersJSON + s.state.bodyLimit
		reply, err := s.state.command(ctx, name, "EVAL", redisRead, 1, name, limit)
		if err != nil {
			return err
		}
		fields, ok := reply.([]any)
		if !ok || len(fields) == 0 {
			return ErrRedisCorrupt
		}
		code, ok := fields[0].(int64)
		if !ok {
			return ErrRedisCorrupt
		}
		if code == 0 && len(fields) == 1 {
			outcome.Kind = ConcurrentInFlight
			return nil
		}
		if code != 1 || len(fields) != 2 {
			return ErrRedisCorrupt
		}
		record, ok := fields[1].(string)
		if !ok || len(record) > limit {
			return ErrRedisCorrupt
		}
		outcome, err = s.state.decodeRedisRecord([]byte(record), fingerprint)
		return err
	}, func() {
		observeOutcome(&s.state.faults[3], outcome.Kind)
	})
	if err != nil {
		return IdempotencyOutcome{}, err
	}
	return outcome, nil
}

// Complete 业务作用：仅在远端仍等于完整原在途值时原子保存完成响应并设置重放TTL。
// 参数说明：
// - ctx：本次原操作期限。
// - key：原四段命名空间。
// - fingerprint：原请求摘要。
// - lease：原执行令牌。
// - response：符合冻结重放策略的响应。
// 返回：远端确认1时true；0表示不持有在途值，错误为未确认且不证明远端未保存。
func (s *RedisIdempotencyStore) Complete(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease, response StoredResponse) (bool, error) {
	if s == nil || s.state == nil {
		return false, ErrInvalid
	}
	owned := false
	err := s.state.run(ctx, func() error {
		name, err := RedisKey(key)
		if err != nil {
			return err
		}
		if _, err := responseSize(response, s.state.bodyLimit, s.state.headers); err != nil {
			return err
		}
		suffix, err := encodeRedisResponse(response)
		if err != nil {
			return err
		}
		owned, err = s.state.ownership(ctx, redisComplete, name, encodeRedisInFlight(fingerprint, lease), suffix, s.state.completedMS)
		return err
	}, func() {
		observeOwnership(&s.state.faults[4], owned, "complete")
	})
	return owned && err == nil, err
}

// Abort 业务作用：以完整原在途值执行原子删除，不清除完成记录或新owner的令牌。
// 参数说明：
// - ctx：本次操作期限。
// - key：原命名空间。
// - fingerprint：原请求摘要。
// - lease：原执行令牌。
// 返回：确认删除时true，已完成、过期或换owner时false；错误不能证明远端仍存在，宿主须先确认业务实际结束。
func (s *RedisIdempotencyStore) Abort(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (bool, error) {
	if s == nil || s.state == nil {
		return false, ErrInvalid
	}
	owned := false
	err := s.state.run(ctx, func() error {
		name, err := RedisKey(key)
		if err != nil {
			return err
		}
		owned, err = s.state.ownership(ctx, redisAbort, name, encodeRedisInFlight(fingerprint, lease))
		return err
	}, func() {
		observeOwnership(&s.state.faults[4], owned, "abort")
	})
	return owned && err == nil, err
}

// ownership 业务作用：对单键脚本要求精确0或1回执，不把异常服务端结果当作所有权确认。
// 参数说明：
// - ctx：原操作context。
// - script：固定Complete或Abort脚本。
// - name：已经编码的单个完整键。
// - args：已验证并有界的原值、可选完成后缀及TTL。
// 返回：1为true、0为false，其它类型或数值拒绝；原I/O错误不做命令重放。
func (s *redisState) ownership(ctx context.Context, script string, name string, args ...any) (bool, error) {
	command := []any{
		"EVAL",
		script,
		1,
		name,
	}
	command = append(command, args...)
	reply, err := s.command(ctx, name, command...)
	if err != nil {
		return false, err
	}
	code, ok := reply.(int64)
	if !ok || code != 0 && code != 1 {
		return false, ErrRedisCorrupt
	}
	return code == 1, nil
}

// String 业务作用：避免默认格式化展开借入客户端、连接地址或凭据。
// 参数说明: 无。
// 返回：固定存储类型摘要。
func (s RedisIdempotencyStore) String() string {
	return "naidempotency.RedisIdempotencyStore"
}

// GoString 业务作用：保持详细诊断同样不展开客户端私有材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (s RedisIdempotencyStore) GoString() string {
	return s.String()
}
