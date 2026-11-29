package naobject

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

// 首次固定原帧组和每个实际编码承诺，原计划不允许被后来声明或正文改写。
var freezeNFSVideoFrame = redis.NewScript(`
local seal = redis.call("HGET", KEYS[1], "seal")
if not seal then
    if redis.call("HLEN", KEYS[1]) ~= 0 then
        return "CONFLICT"
    end
    redis.call("HSET", KEYS[1], "seal", ARGV[1])
elseif seal ~= ARGV[1] or redis.call("HLEN", KEYS[1]) > tonumber(ARGV[2]) + 1 then
    return "CONFLICT"
end
local field = "frame:" .. ARGV[3]
local saved = redis.call("HGET", KEYS[1], field)
if saved then
    return saved
end
if ARGV[4] == "" then
    return "PREPARE"
end
redis.call("HSET", KEYS[1], field, ARGV[4])
return ARGV[4]
`)

// 只允许本次已查证并同步的物理帧推进到永久可读的完成记录。
var confirmNFSVideoFrame = redis.NewScript(`
local field = "frame:" .. ARGV[2]
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] then
    return 0
end
local saved = redis.call("HGET", KEYS[1], field)
if saved == "C:" .. ARGV[3] then
    return 1
end
if saved ~= "P:" .. ARGV[3] then
    return 0
end
redis.call("HSET", KEYS[1], field, "C:" .. ARGV[3])
return 1
`)

type nfsVideoKey struct {
	key   string
	seal  string
	count int
}

type nfsVideoFrameRecord struct {
	stored   bool
	complete bool
	bytes    int64
	sha      [32]byte
	wire     string
}

// freezeVideoFrame 业务作用：读取原帧承诺或持久固定新编码正文的长度和摘要。
// 参数说明：
// - ctx：读取或提交 Redis 的期限。
// - plan：原卷主对象及帧组的持久证据。
// - ordinal：本次需核对的一基帧序号。
// - body：已生成的原帧，nil 时只读取现有记录。
// 返回：待准备、已登记或已完成的原承诺。声明、记录或同槽证据不符时拒绝。
func (p *NFSChunkPublisher) freezeVideoFrame(ctx context.Context, plan nfsVideoKey, ordinal int, body []byte) (nfsVideoFrameRecord, error) {
	var proposal string
	if body != nil {
		digest := sha256.Sum256(body)
		proposal = "P:" + strconv.Itoa(len(body)) + ":" + hex.EncodeToString(digest[:])
	}
	saved, err := freezeNFSVideoFrame.Run(ctx, p.sessions.store.client, []string{plan.key},
		plan.seal, plan.count, ordinal, proposal).Text()
	if err != nil {
		return nfsVideoFrameRecord{}, cacheErr("NFS 派生帧承诺未确认: %v", err)
	}
	if saved == "PREPARE" && proposal == "" {
		return nfsVideoFrameRecord{}, nil
	}
	parts := strings.Split(saved, ":")
	if len(parts) != 3 || (parts[0] != "C" && parts[0] != "P") {
		return nfsVideoFrameRecord{}, chunkErr("NFS 帧组声明或原帧状态冲突")
	}
	size, sizeErr := strconv.ParseInt(parts[1], 10, 64)
	raw, digestErr := hex.DecodeString(parts[2])
	if sizeErr != nil || size <= 0 || size > maxVideoFrameBytes || strconv.FormatInt(size, 10) != parts[1] ||
		digestErr != nil || len(raw) != sha256.Size || hex.EncodeToString(raw) != parts[2] {
		return nfsVideoFrameRecord{}, chunkErr("NFS 已登记帧尺寸或摘要无效")
	}
	if proposal != "" && proposal[2:] != saved[2:] {
		// 原帧已取得自己的内容承诺，后来编码器不能发布同名不同字节。
		return nfsVideoFrameRecord{}, chunkErr("NFS 视频帧与原编码承诺不符")
	}
	return nfsVideoFrameRecord{
		stored:   true,
		complete: parts[0] == "C",
		bytes:    size,
		sha:      [32]byte(raw),
		wire:     saved[2:],
	}, nil
}

// confirmVideoFrame 业务作用：保存已经按原目标查证并同步的物理帧。
// 参数说明：
// - ctx：本次确认的期限。
// - plan：主对象与派生组的原持久证据。
// - ordinal：要确认的帧序号。
// - frame：本次已从文件系统复验的原记录。
// 返回：已经得到持久确认时成功；回包未知时保留原文件与计划等待查证。
func (p *NFSChunkPublisher) confirmVideoFrame(ctx context.Context, plan nfsVideoKey, ordinal int, frame nfsVideoFrameRecord) error {
	saved, err := confirmNFSVideoFrame.Run(ctx, p.sessions.store.client, []string{plan.key},
		plan.seal, ordinal, frame.wire).Int()
	if err != nil {
		return cacheErr("NFS 派生帧结果未确认: %v", err)
	}
	if saved != 1 {
		return chunkErr("NFS 派生帧原确认权已失效")
	}
	return nil
}
