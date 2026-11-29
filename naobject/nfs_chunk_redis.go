package naobject

import (
	"context"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// 计划、目标位置及同片内容在同一个 Redis 键内裁决，首片竞争无法把两个上传拼成一个对象。
var nfsAppendChunk = redis.NewScript(`
local state = redis.call("HMGET", KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4])
if not state[1] then
    if redis.call("HLEN", KEYS[1]) ~= 0 then
        return -3
    end
    redis.call("HSET", KEYS[1], ARGV[1], ARGV[5], ARGV[2], ARGV[6], ARGV[3], ARGV[7], ARGV[4], ARGV[8])
else
    if not state[2] or not state[3] then
        return -3
    end
    if state[1] ~= ARGV[5] or state[2] ~= ARGV[6] or state[3] ~= ARGV[7] then
        return -1
    end
    if state[4] then
        if state[4] == ARGV[8] then
            return 0
        end
        return -2
    end
    redis.call("HSET", KEYS[1], ARGV[4], ARGV[8])
end
redis.call("PEXPIRE", KEYS[1], ARGV[9])
return 1
`)

// writeNFSChunk 业务作用：在一个 Redis 原子操作内固定计划并保存唯一序号的正文。
// 参数说明：
// - ctx：当前上传请求的范围。
// - chunk：已校验序号和总片数的上传声明及原字节。
// 返回：新片保存或同一原片重复时成功，计划、原文冲突或缓存故障时返回错误。
func (s *RedisChunkStore) writeNFSChunk(ctx context.Context, chunk Chunk) error {
	filename := chunk.Param.Filename
	meta := nfsMetaFields(filename)
	// 脚本只写原文件键。失去响应后可用相同计划和原字节重投，重复确认不延长保留期。
	code, err := nfsAppendChunk.Run(ctx, s.client, []string{filename},
		meta[0], meta[1], meta[2], strconv.Itoa(int(chunk.Number)), strconv.Itoa(int(chunk.Chunks)),
		chunk.Param.PrefixPath, chunk.Param.PostfixPath, chunk.Param.Data, expire24hMs).Int()
	if err != nil {
		return cacheErr("无法确认 NFS 分片写入: %v", err)
	}
	switch code {
	case 0, 1:
		return nil
	case -1:
		return chunkErr("分片总数或目标位置与已有上传计划不一致")
	case -2:
		return chunkErr("分片正文与已有序号不一致")
	case -3:
		return chunkErr("已有分片缺少完整上传计划")
	default:
		return cacheErr("NFS 分片写入回执无效")
	}
}
