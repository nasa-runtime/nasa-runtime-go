// chunk_store.go —— ChunkStore 抽象（替 Java SimpleCache 的 hash 用法）+ 默认 redis 实现（go-redis）。
//
// ⚠ 异构值：同一 hash 的 field 值类型不一（分片 bytes / etag string / 计数 int / 路径 string），
// 统一按 []byte 存取，调用方按 field 语义解码（对照 Rust chunk_store.rs）。
package naobject

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// ChunkStore 分片缓存抽象。值统一为字节（异构语义由调用方解码）。对照 Rust trait ChunkStore。
type ChunkStore interface {
	// HGet 取一个 field 的字节值；field 不存在返回 (nil, nil)。
	HGet(ctx context.Context, key, field string) ([]byte, error)
	// HGetAll 取整表 field→bytes。
	HGetAll(ctx context.Context, key string) (map[string][]byte, error)
	// HSet 写一个 field。
	HSet(ctx context.Context, key, field string, val []byte) error
	// HKeys 取所有 field 名。
	HKeys(ctx context.Context, key string) ([]string, error)
	// Expire 设过期（毫秒，对照 Rust PEXPIRE）。
	Expire(ctx context.Context, key string, ms int64) error
	// Del 删整个 key。
	Del(ctx context.Context, key string) error
	// DelFields HDEL 指定 fields。
	DelFields(ctx context.Context, key string, fields ...string) error
}

// RedisChunkStore 默认 ChunkStore 实现：走 go-redis hash 命令。对照 Rust RedisChunkStore（nedis）。
type RedisChunkStore struct {
	client redis.Cmdable // 单机/集群/Ring 均可，go-redis 统一 Cmdable 接口
}

// NewRedisChunkStore 用现有 go-redis 客户端构造（调用方注入，不在此建连）。
func NewRedisChunkStore(client redis.Cmdable) *RedisChunkStore {
	return &RedisChunkStore{client: client}
}

// HGet 取 field 字节值；field/key 不存在（redis.Nil）→ (nil, nil)（对照 Rust Option::None）。
func (s *RedisChunkStore) HGet(ctx context.Context, key, field string) ([]byte, error) {
	b, err := s.client.HGet(ctx, key, field).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, cacheErr("hget: %v", err)
	}
	return b, nil
}

// HGetAll 取整表；go-redis 返回 map[string]string，逐项转 []byte。
func (s *RedisChunkStore) HGetAll(ctx context.Context, key string) (map[string][]byte, error) {
	m, err := s.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, cacheErr("hgetall: %v", err)
	}
	out := make(map[string][]byte, len(m))
	for k, v := range m {
		out[k] = []byte(v)
	}
	return out, nil
}

// HSet 写一个 field。
func (s *RedisChunkStore) HSet(ctx context.Context, key, field string, val []byte) error {
	if err := s.client.HSet(ctx, key, field, val).Err(); err != nil {
		return cacheErr("hset: %v", err)
	}
	return nil
}

// HKeys 取所有 field 名。
func (s *RedisChunkStore) HKeys(ctx context.Context, key string) ([]string, error) {
	ks, err := s.client.HKeys(ctx, key).Result()
	if err != nil {
		return nil, cacheErr("hkeys: %v", err)
	}
	return ks, nil
}

// Expire 设过期（毫秒精度，对照 Rust PEXPIRE → go-redis PExpire）。
func (s *RedisChunkStore) Expire(ctx context.Context, key string, ms int64) error {
	if err := s.client.PExpire(ctx, key, time.Duration(ms)*time.Millisecond).Err(); err != nil {
		return cacheErr("pexpire: %v", err)
	}
	return nil
}

// Del 删整个 key。
func (s *RedisChunkStore) Del(ctx context.Context, key string) error {
	if err := s.client.Del(ctx, key).Err(); err != nil {
		return cacheErr("del: %v", err)
	}
	return nil
}

// DelFields HDEL 指定 fields。
func (s *RedisChunkStore) DelFields(ctx context.Context, key string, fields ...string) error {
	if len(fields) == 0 {
		return nil
	}
	if err := s.client.HDel(ctx, key, fields...).Err(); err != nil {
		return cacheErr("hdel: %v", err)
	}
	return nil
}
