package partition

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// redisutil.go —— redis.Value 解析辅助 + Lua eval 薄封装 + 随机 token（无第三方 uuid 依赖）。

// randToken 生成一个 32 位十六进制随机 token（替代 Rust 的 uuid::Uuid::simple；crypto/rand，stdlib）。
// 用于 owner lease token / park_id / nonce / operation_id 等需要全局唯一标识的场景。
func randToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// asString 把 Lua/redis 返回的标量转字符串（[]byte / string / int64 都接受）。
func asString(v interface{}) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case nil:
		return ""
	default:
		return ""
	}
}

// asBytes 把 redis 返回的标量转 []byte（payload 提取用，保字节保真）。
func asBytes(v interface{}) []byte {
	switch x := v.(type) {
	case []byte:
		return x
	case string:
		return []byte(x)
	default:
		return nil
	}
}

// parseUint 解析十进制无符号整数。
func parseUint(s string) (uint64, error) { return strconv.ParseUint(s, 10, 64) }

// evalString 执行 Lua 脚本并把结果当字符串返回（多数 fence/disposition 脚本返回 'OK'/拒绝标签）。
func evalString(ctx context.Context, client redis.UniversalClient, script string, keys []string, args ...interface{}) (string, error) {
	res, err := client.Eval(ctx, script, keys, args...).Result()
	if err != nil {
		return "", wrapRedis(err, "eval 失败")
	}
	return asString(res), nil
}

// hgetStr HGET 返回 *string（字段不存在 → nil，不报错；其余错误上抛）。
func hgetStr(ctx context.Context, client redis.UniversalClient, key, field string) (*string, error) {
	v, err := client.HGet(ctx, key, field).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, wrapRedis(err, "HGET %s %s 失败", key, field)
	}
	return &v, nil
}

// hgetUint HGET 解析为 *uint64（字段不存在 → nil；存在但不可解析 → 协议损坏）。
func hgetUint(ctx context.Context, client redis.UniversalClient, key, field string) (*uint64, error) {
	s, err := hgetStr(ctx, client, key, field)
	if err != nil {
		return nil, err
	}
	if s == nil {
		return nil, nil
	}
	n, perr := parseUint(*s)
	if perr != nil {
		return nil, errProtocol("HGET %s %s 不可解析为整数: %q", key, field, *s)
	}
	return &n, nil
}

// hgetBytes HGET 返回 ([]byte, exists)（payload 读取，保字节）。
func hgetBytes(ctx context.Context, client redis.UniversalClient, key, field string) ([]byte, bool, error) {
	v, err := client.HGet(ctx, key, field).Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, wrapRedis(err, "HGET %s %s 失败", key, field)
	}
	return v, true, nil
}

// getStr GET 返回 *string（key 不存在 → nil）。
func getStr(ctx context.Context, client redis.UniversalClient, key string) (*string, error) {
	v, err := client.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, wrapRedis(err, "GET %s 失败", key)
	}
	return &v, nil
}

// redisNowMs 取 Redis 服务端时间（毫秒）——deadline 的唯一时钟基准（对照 Rust redis_now）。
// TIME 返回 [秒, 微秒]；毫秒 = 秒*1000 + 微秒/1000。fail-closed：响应损坏上抛。
func redisNowMs(ctx context.Context, client redis.UniversalClient) (uint64, error) {
	t, err := client.Time(ctx).Result()
	if err != nil {
		return 0, wrapRedis(err, "TIME 失败")
	}
	// go-redis Time() 返回 time.Time（已合成秒+微秒），直接取毫秒。
	return uint64(t.UnixMilli()), nil
}
