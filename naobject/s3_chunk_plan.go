package naobject

import (
	"context"
	"strconv"

	"github.com/redis/go-redis/v9"
)

const s3MaxUploadParts int32 = 10000

// s3MetaChunks 业务作用：定位 S3 上传在首次出站前固定的完整分片数。
// 参数说明：
// - filename：缓存使用的原上传身份。
// 返回：该上传的总片数字段。
func s3MetaChunks(filename string) string {
	return filename + "-chunks"
}

// 在同一键内固定首次声明，已有旧片而缺少完整计划时保留原记录供检查。
var reserveS3ChunkTotal = redis.NewScript(`
local existing = redis.call("HGET", KEYS[1], ARGV[1])
if existing then
    if existing == ARGV[2] then
        return 1
    end
    return 0
end
if redis.call("HLEN", KEYS[1]) ~= 0 then
    return 0
end
redis.call("HSET", KEYS[1], ARGV[1], ARGV[2])
redis.call("PEXPIRE", KEYS[1], ARGV[3])
return 1
`)

// reserveChunkPlan 业务作用：在任何 S3 调用前固定或复验整个上传的分片数。
// 参数说明：
// - ctx：本次分片请求对本地缓存的期限。
// - filename：本次上传使用的缓存身份。
// - count：已复验在 S3 分片数范围内的声明值。
// 返回：同一完整计划已确认时成功。历史计划缺失、声明冲突或缓存结果不明时拒绝出站。
func (a *NasaAwsS3) reserveChunkPlan(ctx context.Context, filename string, count int32) error {
	field := s3MetaChunks(filename)
	expected := strconv.Itoa(int(count))
	if store, ok := a.store.(*RedisChunkStore); ok {
		// 同键脚本避免两个副本同时把不同片数当作首次计划。
		accepted, err := reserveS3ChunkTotal.Run(ctx, store.client, []string{filename}, field,
			expected, a.config.ChunkCacheTimeoutMs).Int()
		if err != nil {
			return cacheErr("无法确认 S3 分片计划: %v", err)
		}
		if accepted != 1 {
			return chunkErr("S3 分片总数与原上传计划冲突或缺少原计划")
		}
		return nil
	}
	current, err := a.store.HGet(ctx, filename, field)
	if err != nil {
		return err
	}
	if current != nil {
		if string(current) != expected {
			return chunkErr("S3 分片总数与原上传计划冲突")
		}
		return nil
	}
	fields, err := a.store.HKeys(ctx, filename)
	if err != nil {
		return err
	}
	if len(fields) != 0 {
		// 宿主串行接入的缓存也不能用后来的声明采用已存在的旧片。
		return chunkErr("S3 已有分片缺少原上传计划")
	}
	if err := a.store.HSet(ctx, filename, field, []byte(expected)); err != nil {
		return err
	}
	return a.store.Expire(ctx, filename, a.config.ChunkCacheTimeoutMs)
}
