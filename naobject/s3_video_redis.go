package naobject

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// 完整帧组首次固定后保持同一封印。每帧只有已领取的原写入调用可发送，后续调用只查证。
var reserveS3VideoFrame = redis.NewScript(`
local seal = redis.call("HGET", KEYS[1], "seal")
if not seal then
    if redis.call("HLEN", KEYS[1]) ~= 0 then
        return {"CONFLICT"}
    end
    redis.call("HSET", KEYS[1], "seal", ARGV[1])
elseif seal ~= ARGV[1] or redis.call("HLEN", KEYS[1]) > 1 + 6 * tonumber(ARGV[2]) then
    return {"CONFLICT"}
end
local base = "frame:" .. ARGV[3] .. ":"
local v = redis.call("HMGET", KEYS[1], base .. "state", base .. "bytes", base .. "sha", base .. "owner", base .. "tag", base .. "version")
if not v[1] then
    if v[2] or v[3] or v[4] or v[5] or v[6] then
        return {"CONFLICT"}
    end
    if ARGV[4] == "" then
        return {"PREPARE"}
    end
    redis.call("HSET", KEYS[1], base .. "state", "WRITING", base .. "bytes", ARGV[5],
        base .. "sha", ARGV[6], base .. "owner", ARGV[4])
    return {"SEND", ARGV[5], ARGV[6]}
end
if not v[2] or not v[3] then
    return {"CONFLICT"}
end
if v[1] == "WRITING" and v[4] and string.len(v[4]) == 32 and not v[5] and not v[6] then
    if v[4] == ARGV[4] and v[2] == ARGV[5] and v[3] == ARGV[6] then
        return {"SEND", v[2], v[3]}
    end
    return {"LOOKUP", v[2], v[3]}
end
if v[1] == "COMPLETE" and not v[4] and v[5] and v[6] then
    return {"COMPLETE", v[2], v[3], v[5], v[6]}
end
return {"CONFLICT"}
`)

// 只有经过物理读取验证的原阶段可以保存独立的帧版本和 ETag。
var confirmS3VideoFrame = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] then
    return 0
end
local base = "frame:" .. ARGV[2] .. ":"
local v = redis.call("HMGET", KEYS[1], base .. "state", base .. "bytes", base .. "sha", base .. "owner", base .. "tag", base .. "version")
if v[2] ~= ARGV[3] or v[3] ~= ARGV[4] then
    return 0
end
if v[1] == "COMPLETE" then
    if v[5] == ARGV[5] and v[6] == ARGV[6] then
        return 1
    end
    return 0
end
if v[1] ~= "WRITING" or not v[4] or string.len(v[4]) ~= 32 or v[5] or v[6] then
    return 0
end
redis.call("HSET", KEYS[1], base .. "state", "COMPLETE", base .. "tag", ARGV[5], base .. "version", ARGV[6])
redis.call("HDEL", KEYS[1], base .. "owner")
return 1
`)

type s3VideoFrameClaim struct {
	action  string
	bytes   int64
	sha     [32]byte
	tag     string
	version string
}

type s3VideoPlan struct {
	key   string
	seal  string
	count int
}

// frameClaim 业务作用：冻结或读取同一原计划中一个帧对象的持久发布权。
// 参数说明：
// - ctx：同源 Redis 的调用期限。
// - plan：已绑定主对象和帧范围的持久定位。
// - ordinal：帧在声明中的一基顺序。
// - owner：本次真实发布尝试的身份，为空时只准备或查证。
// - body：已生成的帧正文，用于冻结字节数和摘要。
// 返回：准备、实际出站、只读查证或已确认回执。原计划或状态冲突时拒绝。
func (s *S3MultipartSessions) frameClaim(ctx context.Context, plan s3VideoPlan, ordinal int, owner string, body []byte) (s3VideoFrameClaim, error) {
	var digest string
	if owner != "" {
		sum := sha256.Sum256(body)
		digest = hex.EncodeToString(sum[:])
	}
	reply, err := reserveS3VideoFrame.Run(ctx, s.store.client, []string{plan.key},
		plan.seal, plan.count, ordinal, owner, len(body), digest).StringSlice()
	if err != nil {
		return s3VideoFrameClaim{}, fmt.Errorf("%w: 读取派生帧权威: %w", ErrS3MultipartUnknown, err)
	}
	if len(reply) == 1 && reply[0] == "CONFLICT" {
		return s3VideoFrameClaim{}, ErrS3MultipartConflict
	}
	if len(reply) == 1 && reply[0] == "PREPARE" && owner == "" {
		return s3VideoFrameClaim{action: "PREPARE"}, nil
	}
	if len(reply) != 3 && len(reply) != 5 {
		return s3VideoFrameClaim{}, ErrS3MultipartUnknown
	}
	count, err := strconv.ParseInt(reply[1], 10, 64)
	raw, hexErr := hex.DecodeString(reply[2])
	if err != nil || count <= 0 || count > maxVideoFrameBytes || strconv.FormatInt(count, 10) != reply[1] ||
		hexErr != nil || len(raw) != sha256.Size || hex.EncodeToString(raw) != reply[2] {
		return s3VideoFrameClaim{}, ErrS3MultipartUnknown
	}
	claim := s3VideoFrameClaim{action: reply[0], bytes: count, sha: [32]byte(raw)}
	switch claim.action {
	case "SEND":
		if len(reply) != 3 || owner == "" || count != int64(len(body)) || digest != reply[2] {
			return s3VideoFrameClaim{}, ErrS3MultipartUnknown
		}
	case "LOOKUP":
		if len(reply) != 3 {
			return s3VideoFrameClaim{}, ErrS3MultipartUnknown
		}
	case "COMPLETE":
		if len(reply) != 5 || !validS3ETag(reply[3]) || !validS3VersionID(reply[4]) {
			return s3VideoFrameClaim{}, ErrS3MultipartUnknown
		}
		claim.tag, claim.version = reply[3], reply[4]
	default:
		return s3VideoFrameClaim{}, ErrS3MultipartUnknown
	}
	return claim, nil
}

// saveVideoFrame 业务作用：在物理写入或查证之后持久保存单帧的原版本回执。
// 参数说明：
// - ctx：持久确认的期限。
// - plan：固定已知主对象和声明的原帧计划。
// - ordinal：该派生对象的确切一基序号。
// - frame：已查证原长度、摘要、ETag 及可用版本的回执。
// 返回：同一确认持久后成功；结果不明时原帧仍可按该计划查证。
func (s *S3MultipartSessions) saveVideoFrame(ctx context.Context, plan s3VideoPlan, ordinal int, frame S3VideoFrameReceipt) error {
	saved, err := confirmS3VideoFrame.Run(ctx, s.store.client, []string{plan.key}, plan.seal, ordinal,
		frame.Bytes, hex.EncodeToString(frame.SHA256[:]), frame.ETag, frame.VersionID).Int()
	if err != nil {
		return fmt.Errorf("%w: 持久确认派生帧: %w", ErrS3MultipartUnknown, err)
	}
	if saved != 1 {
		return ErrS3MultipartConflict
	}
	return nil
}
