package namapper_core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"reflect"

	"github.com/redis/go-redis/v9"
)

const MaxRedisMapperTTLMilliseconds uint64 = 365 * 24 * 60 * 60 * 1000

var ErrRedisMapperTTLInvalid = errors.New("namapper: invalid Redis cache TTL")
var ErrRedisMapperFieldTTL = errors.New("namapper: Redis hash field TTL unavailable")

type RedisMapperTTLPolicy uint8

const (
	RedisMapperFieldTTLOnly RedisMapperTTLPolicy = iota + 1
	RedisMapperFieldTTLWithKeyFallback
)

type RedisMapperL2CacheConfig struct {
	Client        redis.Cmdable
	TTLPolicy     RedisMapperTTLPolicy
	MaxInFlight   int
	MaxFlights    int
	MaxKeyBytes   int
	MaxValueBytes int
}

type redisMapperCacheBackend struct {
	client redis.Cmdable
	script string
}

type mapperCacheTTLValidator interface {
	// validateWriteTTL 业务作用：由本包冻结后端在回源前裁决期限，不接入请求提供的任意预检回调。
	// 参数说明：
	// - ttl：本次原可选期限副本。
	// 返回：符合后端声明时nil，否则在读取或loader之前拒绝，不执行I/O。
	validateWriteTTL(ttl *uint64) error
}

// mapperRedisFieldWriteLua 先确认撤下新值的权限；字段过期失败必须在同一执行段删除新值，不能留下永久缓存。
const mapperRedisFieldWriteLua = `
if not redis.acl_check_cmd('HSET', KEYS[1], ARGV[1], ARGV[2]) or
   not redis.acl_check_cmd('HDEL', KEYS[1], ARGV[1]) then
    return redis.error_reply('cache write and cleanup permissions required')
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
local result = redis.pcall('HPEXPIRE', KEYS[1], ARGV[3], 'FIELDS', 1, ARGV[1])
if result.err then
    redis.call('HDEL', KEYS[1], ARGV[1])
    return redis.error_reply('cache expiration unavailable')
end
if result[1] ~= 1 then
    redis.call('HDEL', KEYS[1], ARGV[1])
    return redis.error_reply('cache expiration rejected')
end
return 1
`

// mapperRedisKeyFallbackWriteLua 只在字段命令明确不支持且宿主选择整键回退时扩大过期范围，其它失败仍撤下新值。
const mapperRedisKeyFallbackWriteLua = `
if not redis.acl_check_cmd('HSET', KEYS[1], ARGV[1], ARGV[2]) or
   not redis.acl_check_cmd('HDEL', KEYS[1], ARGV[1]) then
    return redis.error_reply('cache write and cleanup permissions required')
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
local result = redis.pcall('HPEXPIRE', KEYS[1], ARGV[3], 'FIELDS', 1, ARGV[1])
if result.err then
    local message = string.lower(result.err)
    if string.find(message, 'unknown command') or string.find(message, 'unsupported command') or string.find(message, '^err unknown redis command') then
        local fallback = redis.pcall('PEXPIRE', KEYS[1], ARGV[3])
        if type(fallback) == 'number' and fallback == 1 then return 1 end
    end
    redis.call('HDEL', KEYS[1], ARGV[1])
    return redis.error_reply('cache expiration unavailable')
end
if result[1] ~= 1 then
    redis.call('HDEL', KEYS[1], ARGV[1])
    return redis.error_reply('cache expiration rejected')
end
return 1
`

// mapperRedisFieldProbeLua 先拒绝已有键并验证完整清理权限；观察与删除同属原服务端执行段，取消等待不能跳过清理。
const mapperRedisFieldProbeLua = `
if redis.call('EXISTS', KEYS[1]) ~= 0 then
    return redis.error_reply('cache probe key already exists')
end
if not redis.acl_check_cmd('HSET', KEYS[1], 'probe', '1') or
   not redis.acl_check_cmd('DEL', KEYS[1]) then
    return redis.error_reply('cache probe and cleanup permissions required')
end
redis.call('HSET', KEYS[1], 'probe', '1')
local result = redis.pcall('HPEXPIRE', KEYS[1], 5000, 'FIELDS', 1, 'probe')
local ttl = redis.pcall('HPTTL', KEYS[1], 'FIELDS', 1, 'probe')
local key_ttl = redis.pcall('PTTL', KEYS[1])
redis.call('DEL', KEYS[1])
if result.err or ttl.err or result[1] ~= 1 or ttl[1] <= 0 or ttl[1] > 5000 or type(key_ttl) ~= 'number' or key_ttl ~= -1 then
    return redis.error_reply('hash field TTL required')
end
return 1
`

// NewRedisMapperL2Cache 业务作用：借用原Redis客户端构造有界Hash二级缓存，显式固定字段过期及可选整键回退语义。
// 参数说明：
// - config：非nil原Cmdable、明确TTLPolicy及与SingleFlightMapperL2Cache相同的完整调用、字段和字节预算；不修改SDK重试、连接或超时设置。
// 返回：具有Get、Put、Evict、ClearKey、GetOrLoad及排干能力的原包装器；无效声明不发命令，不创建或关闭Redis连接。
func NewRedisMapperL2Cache(config RedisMapperL2CacheConfig) (*SingleFlightMapperL2Cache, error) {
	if !validMapperRedisClient(config.Client) || config.TTLPolicy != RedisMapperFieldTTLOnly && config.TTLPolicy != RedisMapperFieldTTLWithKeyFallback {
		observeMapperCache(context.Background(), true, ErrMapperCacheInvalid)
		return nil, ErrMapperCacheInvalid
	}
	script := mapperRedisFieldWriteLua
	if config.TTLPolicy == RedisMapperFieldTTLWithKeyFallback {
		script = mapperRedisKeyFallbackWriteLua
	}
	return NewSingleFlightMapperL2Cache(SingleFlightMapperL2CacheConfig{
		Inner: &redisMapperCacheBackend{
			client: config.Client,
			script: script,
		},
		MaxInFlight:   config.MaxInFlight,
		MaxFlights:    config.MaxFlights,
		MaxKeyBytes:   config.MaxKeyBytes,
		MaxValueBytes: config.MaxValueBytes,
	})
}

// AssertRedisMapperHashFieldTTL 业务作用：在开放业务前用隔离探针确认字段TTL可写可读且未扩大为整键过期。
// 参数说明：
// - ctx：实际启动预算，探测同步退出前不得关闭借用客户端。
// - client：宿主拥有的原客户端；探针只覆盖该次命令实际路由到的节点和键权限。
// 返回：字段TTL及同执行段清理均确认后nil；失败不交付可用缓存或推断其它分片能力，不修改运行中客户端。
func AssertRedisMapperHashFieldTTL(ctx context.Context, client redis.Cmdable) (err error) {
	completed := false
	defer func() {
		observeMapperCache(ctx, completed, err)
	}()
	if ctx == nil || !validMapperRedisClient(client) {
		completed = true
		return ErrMapperCacheInvalid
	}
	if err := ctx.Err(); err != nil {
		completed = true
		return err
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		completed = true
		return ErrRedisMapperFieldTTL
	}
	key := "namapper:hash-field-ttl-probe:go:" + hex.EncodeToString(random[:])
	result, err := client.Eval(ctx, mapperRedisFieldProbeLua, []string{key}).Int64()
	if err != nil {
		completed = true
		return err
	}
	if result != 1 {
		completed = true
		return ErrRedisMapperFieldTTL
	}
	err = ctx.Err()
	completed = true
	if err == nil {
		mapperCacheLogger.InfoContext(ctx, "Mapper Redis hash field TTL confirmed", "operation", "cache_field_ttl_confirmed")
	}
	return err
}

// validMapperRedisClient 业务作用：在任何宿主调用前拒绝缺失及接口内的typed nil客户端。
// 参数说明：
// - client：原借用客户端接口。
// 返回：实际非nil值为true，不调用客户端方法或展开连接材料。
func validMapperRedisClient(client redis.Cmdable) bool {
	if client == nil {
		return false
	}
	value := reflect.ValueOf(client)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return !value.IsNil()
	}
	return true
}

// validateWriteTTL 业务作用：在读取或执行loader之前验证Redis过期参数，避免非法TTL附带数据库工作或永久字段。
// 参数说明：
// - ttl：入口冻结的可选毫秒期限，nil允许无过期写入。
// 返回：nil或1毫秒至365天为nil，零值及超界拒绝且不发Redis命令。
func (r *redisMapperCacheBackend) validateWriteTTL(ttl *uint64) error {
	if ttl != nil && (*ttl == 0 || *ttl > MaxRedisMapperTTLMilliseconds) {
		return ErrRedisMapperTTLInvalid
	}
	return nil
}

// Get 业务作用：将原命名空间和查询字段直接映射到Redis Hash读取，只有真实nil回复表示未命中。
// 参数说明：
// - ctx：原SDK预算。
// - key：完整原Redis Hash键，不追加租户或来源前缀。
// - hashKey：完整原查询字段。
// 返回：编码及命中标记；空编码可命中，网络或权限错误保留原原因，不触发loader。
func (r *redisMapperCacheBackend) Get(ctx context.Context, key, hashKey string) ([]byte, bool, error) {
	value, err := r.client.HGet(ctx, key, hashKey).Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	return value, err == nil, err
}

// Put 业务作用：将完整编码写入原Hash字段，正TTL与失败撤下新值在同一服务端脚本执行。
// 参数说明：
// - ctx：原SDK预算。
// - key：完整原命名空间。
// - hashKey：原查询字段。
// - value：原包装器提供的独立编码。
// - ttl：nil执行HSET，否则使用1毫秒至365天期限及冻结的TTL政策。
// 返回：真实写入确认或原错误；失败不证明远端未生效，不自动重跑loader。
func (r *redisMapperCacheBackend) Put(ctx context.Context, key, hashKey string, value []byte, ttl *uint64) error {
	if err := r.validateWriteTTL(ttl); err != nil {
		return err
	}
	if ttl == nil {
		return r.client.HSet(ctx, key, hashKey, value).Err()
	}
	result, err := r.client.Eval(ctx, r.script, []string{key}, hashKey, value, *ttl).Int64()
	if err != nil {
		return err
	}
	if result != 1 {
		return ErrRedisMapperFieldTTL
	}
	return nil
}

// Evict 业务作用：删除原Hash中的单个查询字段，不改变其它字段或在途回填权。
// 参数说明：
// - ctx：原SDK预算。
// - key：原Hash命名空间。
// - hashKey：原查询字段。
// 返回：HDEL确认后nil，缺失也成功；远端结果未知不自动重放。
func (r *redisMapperCacheBackend) Evict(ctx context.Context, key, hashKey string) error {
	return r.client.HDel(ctx, key, hashKey).Err()
}

// ClearKey 业务作用：删除原命名空间整个Hash，包含其中全部查询字段。
// 参数说明：
// - ctx：原SDK预算。
// - key：调用方已授权的完整Hash键。
// 返回：DEL确认后nil，缺失也成功；不得把共享命名空间当作仅当前调用的字段。
func (r *redisMapperCacheBackend) ClearKey(ctx context.Context, key string) error {
	return r.client.Del(ctx, key).Err()
}
