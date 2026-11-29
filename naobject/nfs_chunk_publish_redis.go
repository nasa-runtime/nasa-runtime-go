package naobject

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// 先确认原计划和全部物理位置，再冻结目标卷及发布责任。发布结果未确认期间保留原片供恢复。
var prepareNFSChunkPublish = redis.NewScript(`
local state = redis.call("HGET", KEYS[1], "state")
if state == "COMPLETE" then
    if redis.call("HGET", KEYS[1], "seal") ~= ARGV[5] or
       redis.call("HGET", KEYS[1], "volume") ~= ARGV[2] or
       redis.call("HGET", KEYS[1], "target") ~= ARGV[3] then
        return "CONFLICT"
    end
    return "COMPLETE"
end
local manifest = redis.call("HGET", KEYS[1], "manifest")
if not manifest then
    return "MISSING"
end
if manifest ~= ARGV[1] then
    return "CONFLICT"
end
if state == "PUBLISHING" then
    if redis.call("HGET", KEYS[1], "volume") ~= ARGV[2] or redis.call("HGET", KEYS[1], "target") ~= ARGV[3] then
        return "CONFLICT"
    end
    return state
end
if state ~= "UPLOADING" then
    return "STATE"
end
local parts = tonumber(ARGV[4])
if redis.call("HLEN", KEYS[1]) ~= parts + 2 then
    return "INCOMPLETE"
end
for part = 1, parts do
    if redis.call("HEXISTS", KEYS[1], "part:" .. part) == 0 then
        return "INCOMPLETE"
    end
end
redis.call("HSET", KEYS[1], "state", "PUBLISHING", "volume", ARGV[2], "target", ARGV[3])
redis.call("PERSIST", KEYS[1])
return "PUBLISHING"
`)

// 限制返回分片的实际长度并复验持久发布责任，避免损坏缓存造成越权读取或无界分配。
var readNFSChunkToPublish = redis.NewScript(`
local state = redis.call("HMGET", KEYS[1], "manifest", "state", "volume")
if state[1] ~= ARGV[1] or state[2] ~= "PUBLISHING" or state[3] ~= ARGV[2] then
    return {"STATE"}
end
if redis.call("HEXISTS", KEYS[1], ARGV[3]) == 0 or redis.call("HSTRLEN", KEYS[1], ARGV[3]) ~= tonumber(ARGV[4]) then
    return {"PART"}
end
return {"OK", redis.call("HGET", KEYS[1], ARGV[3])}
`)

// 先保存完整对象的完成凭据，再释放原分片。标记不随分片生命周期清除。
var confirmNFSChunkPublish = redis.NewScript(`
local state = redis.call("HMGET", KEYS[1], "manifest", "state", "volume", "target")
if state[3] ~= ARGV[2] or state[4] ~= ARGV[3] then
    return "STATE"
end
if state[2] == "COMPLETE" then
    if redis.call("HGET", KEYS[1], "seal") ~= ARGV[4] then
        return "STATE"
    end
    return "COMPLETE"
end
if state[2] ~= "PUBLISHING" or state[1] ~= ARGV[1] then
    return "STATE"
end
redis.call("HSET", KEYS[1], "state", "COMPLETE", "seal", ARGV[4])
for part = 1, tonumber(ARGV[5]) do
    redis.call("HDEL", KEYS[1], "part:" .. part)
end
redis.call("HDEL", KEYS[1], "manifest")
return "COMPLETE"
`)

// prepare 业务作用：在访问文件系统前证明原计划已经具备完整分片并固定唯一目标。
// 参数说明：
// - ctx：当前合并调用的期限。
// - plan：需要复验的原上传计划。
// - target：从原上传派生的相对输出路径。
// 返回：已建立发布责任，若已有完成记录则返回 true；身份或分片不符时返回错误。
func (p *NFSChunkPublisher) prepare(ctx context.Context, plan NFSChunkPlan, target string) (bool, error) {
	seal := sha256.Sum256([]byte(plan.manifest))
	outcome, err := prepareNFSChunkPublish.Run(ctx, p.sessions.store.client, []string{plan.key}, plan.manifest,
		p.volumeID, target, len(plan.spec.Parts), hex.EncodeToString(seal[:])).Text()
	if err != nil {
		return false, cacheErr("无法确认 NFS 发布准备: %v", err)
	}
	switch outcome {
	case "PUBLISHING":
		return false, nil
	case "COMPLETE":
		return true, nil
	case "MISSING", "INCOMPLETE":
		return false, chunkErr("NFS 上传计划缺少完整分片")
	default:
		return false, chunkErr("NFS 发布计划、目标卷或持久状态冲突")
	}
}

// readPart 业务作用：只读取当前发布责任下的一个有限源片。
// 参数说明：
// - ctx：原发布调用的读取期限。
// - plan：当前事务需一并复验的原未完成上传。
// - number：物理分片序号。
// 返回：符合预期长度的当前源片，源片缺失或计划发生变化时失败。
func (p *NFSChunkPublisher) readPart(ctx context.Context, plan NFSChunkPlan, number int) ([]byte, error) {
	expected := plan.spec.Parts[number-1]
	reply, err := readNFSChunkToPublish.Run(ctx, p.sessions.store.client, []string{plan.key},
		plan.manifest, p.volumeID, nfsChunkSessionKeyPrefix+strconv.Itoa(number), expected.Bytes).StringSlice()
	if err != nil {
		return nil, cacheErr("无法读取 NFS 发布分片: %v", err)
	}
	if len(reply) != 2 || reply[0] != "OK" {
		return nil, chunkErr("NFS 发布分片缺失或持久计划冲突")
	}
	return []byte(reply[1]), nil
}

// confirm 业务作用：在完整对象实际发布并同步之后确认原计划的稳定完成责任。
// 参数说明：
// - ctx：当前调用的剩余期限。
// - plan：原上传计划和缓存键位置。
// - target：实际已经发布且复验过的固定路径。
// 返回：已确认持久完成时成功。提交结果不明时保留原目标供重试查证。
func (p *NFSChunkPublisher) confirm(ctx context.Context, plan NFSChunkPlan, target string) error {
	seal := sha256.Sum256([]byte(plan.manifest))
	outcome, err := confirmNFSChunkPublish.Run(ctx, p.sessions.store.client, []string{plan.key}, plan.manifest,
		p.volumeID, target, hex.EncodeToString(seal[:]), len(plan.spec.Parts)).Text()
	if err != nil {
		return cacheErr("无法确认 NFS 发布结果: %v", err)
	}
	if outcome != "COMPLETE" {
		return chunkErr("NFS 发布已失去原计划的确认资格")
	}
	return nil
}
