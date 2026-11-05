package cacheable

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"reflect"

	"github.com/redis/go-redis/v9"
)

// MaxGroupedCacheTTLSecs 限制兜底 TTL 为 365 天，回填另加最多 1000 毫秒抖动。
const MaxGroupedCacheTTLSecs int64 = 365 * 24 * 60 * 60

var (
	ErrGroupedCacheConfig  = errors.New("invalid grouped cache configuration")
	ErrGroupedCacheContext = errors.New("grouped cache requires a context")
	ErrGroupedFieldTTL     = errors.New("grouped cache field expiration unavailable")
)

// groupedWriteFieldLua 先确认删除权限；Redis 脚本不回滚，过期失败时必须原子撤下新值。
const groupedWriteFieldLua = `
if not redis.acl_check_cmd('HSET', KEYS[1], ARGV[1], ARGV[2])
    or not redis.acl_check_cmd('HDEL', KEYS[1], ARGV[1]) then
    return redis.error_reply('grouped cache requires HSET and HDEL permission')
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
local expiry = redis.pcall('HPEXPIRE', KEYS[1], ARGV[3], 'FIELDS', 1, ARGV[1])
if expiry.err or expiry[1] ~= 1 then
    redis.call('HDEL', KEYS[1], ARGV[1])
    return redis.error_reply('grouped cache field expiry unavailable')
end
return 1
`

// groupedProbeFieldLua 在写探针前验证清理及过期权限，并在观察后删除探针。
const groupedProbeFieldLua = `
if redis.call('EXISTS', KEYS[1]) ~= 0 then
    return redis.error_reply('grouped cache probe key already exists')
end
if not redis.acl_check_cmd('DEL', KEYS[1])
    or not redis.acl_check_cmd('HSET', KEYS[1], 'probe', '1')
    or not redis.acl_check_cmd('HDEL', KEYS[1], 'probe')
    or not redis.acl_check_cmd('HPEXPIRE', KEYS[1], 5000, 'FIELDS', 1, 'probe')
    or not redis.acl_check_cmd('HPTTL', KEYS[1], 'FIELDS', 1, 'probe') then
    return redis.error_reply('grouped cache probe permissions are insufficient')
end
redis.call('HSET', KEYS[1], 'probe', '1')
local expiry = redis.pcall('HPEXPIRE', KEYS[1], 5000, 'FIELDS', 1, 'probe')
if expiry.err or expiry[1] ~= 1 then
    redis.call('DEL', KEYS[1])
    return redis.error_reply('grouped cache field expiry unavailable')
end
local ttl = redis.pcall('HPTTL', KEYS[1], 'FIELDS', 1, 'probe')
redis.call('DEL', KEYS[1])
if ttl.err then
    return redis.error_reply('grouped cache field TTL cannot be observed')
end
return ttl[1]
`

// GroupedCacheStats 分别累计已确认的回填和失败或未确认的回填，不包含读取、探针和失效操作。
// WriteFailures 不证明服务端没有写入；两个字段独立读取，不提供跨字段的原子快照。
type GroupedCacheStats struct {
	WriteSuccesses uint64
	WriteFailures  uint64
}

// TryNewGroupedCache 业务作用：在不访问 Redis 的情况下校验并创建分组缓存。
// 参数说明：
// - rds：宿主拥有的非 nil Redis 客户端，构造器不关闭该客户端。
// - backstopTTLSecs：0 到 MaxGroupedCacheTTLSecs 的秒数，零值允许永久字段。
// 返回：有效配置对应的缓存；客户端缺失、负 TTL 或 TTL 超界时返回 ErrGroupedCacheConfig。
func TryNewGroupedCache(rds redis.Cmdable, backstopTTLSecs int64) (*GroupedCache, error) {
	if rds == nil {
		return nil, fmt.Errorf("%w: missing Redis client", ErrGroupedCacheConfig)
	}
	value := reflect.ValueOf(rds)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		if value.IsNil() {
			return nil, fmt.Errorf("%w: missing Redis client", ErrGroupedCacheConfig)
		}
	}
	// 先限定业务范围再换算毫秒，避免溢出把正 TTL 变为永久字段或非法过期值。
	if backstopTTLSecs < 0 || backstopTTLSecs > MaxGroupedCacheTTLSecs {
		return nil, fmt.Errorf("%w: field TTL out of range", ErrGroupedCacheConfig)
	}
	return &GroupedCache{
		redis:         rds,
		backstopTTLMs: backstopTTLSecs * 1000,
		lockTTLMs:     3000,
		waitMs:        1000,
		pollMs:        20,
		clearMap:      make(map[string]map[string]struct{}),
	}, nil
}

// PrepareGroupedCache 业务作用：在开放业务流量前完成配置校验和字段过期能力探测。
// 参数说明：
// - ctx：宿主提供的启动取消与期限。
// - rds：宿主拥有的 Redis 客户端。
// - backstopTTLSecs：字段兜底 TTL 秒数，零值不要求字段过期能力。
// 返回：配置有效且必要能力得到确认后返回缓存；失败返回 nil 和错误，不关闭借用客户端。
func PrepareGroupedCache(ctx context.Context, rds redis.Cmdable, backstopTTLSecs int64) (*GroupedCache, error) {
	g, err := TryNewGroupedCache(rds, backstopTTLSecs)
	if err != nil {
		return nil, err
	}
	if err := g.VerifyFieldTTL(ctx); err != nil {
		return nil, err
	}
	return g, nil
}

// VerifyFieldTTL 业务作用：确认当前连接在探针键上能写入、观察及清理有期限的 Hash 字段。
// 参数说明：
// - ctx：探针操作的取消和期限，不能为 nil。
// 返回：零 TTL 无 I/O 成功；正 TTL 需要 Redis 7.4+ 的字段过期能力及探针权限。
// 探针键为 cache:field-probe:go: 加随机串；成功不保证其它分片、业务键权限或后续可用性。
func (g *GroupedCache) VerifyFieldTTL(ctx context.Context) error {
	if ctx == nil {
		return ErrGroupedCacheContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.backstopTTLMs == 0 {
		return nil
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return fmt.Errorf("%w: probe identity unavailable", ErrGroupedFieldTTL)
	}
	key := "cache:field-probe:go:" + hex.EncodeToString(random[:])
	ttl, err := g.redis.Eval(ctx, groupedProbeFieldLua, []string{key}).Int64()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrGroupedFieldTTL, err)
	}
	if ttl <= 0 || ttl > 5000 {
		return fmt.Errorf("%w: invalid probe TTL", ErrGroupedFieldTTL)
	}
	return nil
}

// Stats 业务作用：提供宿主可采集的回填写入确认与失败计数。
// 参数说明: 无。
// 返回：当前累计值，不清零计数，不包含缓存未命中或 loader 错误。
func (g *GroupedCache) Stats() GroupedCacheStats {
	return GroupedCacheStats{
		WriteSuccesses: g.writeSuccess.Load(),
		WriteFailures:  g.writeFailure.Load(),
	}
}

// writeField 业务作用：使回填值和正 TTL 处于同一个 Redis 原子执行段。
// 参数说明：
// - ctx：缓存写入的取消和期限。
// - group：Hash 完整键。
// - field：目标字段。
// - payload：已经序列化的业务数据。
// 返回：确认写入及必要过期设置后成功；错误包含命令拒绝和结果未知，不自行重放 loader。
func (g *GroupedCache) writeField(ctx context.Context, group, field string, payload []byte) error {
	if g.backstopTTLMs == 0 {
		return g.redis.HSet(ctx, group, field, payload).Err()
	}
	// HSET 会清除已有字段的过期；必须在同一脚本重设期限，失败立即撤下本次字段。
	ttl := g.backstopTTLMs + mrand.Int64N(1001)
	result, err := g.redis.Eval(ctx, groupedWriteFieldLua, []string{group}, field, payload, ttl).Int64()
	if err != nil {
		return err
	}
	if result != 1 {
		return ErrGroupedFieldTTL
	}
	return nil
}
