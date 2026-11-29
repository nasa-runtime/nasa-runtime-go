package naobject

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/redis/go-redis/v9"
)

// 只有已固定原目标的未完成发布可以退役。确认后在同一次更新中保留原身份并释放源片。
var retireNFSChunkPublication = redis.NewScript(`
local values = redis.call("HMGET", KEYS[1], "state", "manifest", "volume", "target", "seal")
if values[3] ~= ARGV[2] or values[4] ~= ARGV[3] then
    return "CONFLICT"
end
if values[1] == "RETIRED" and values[5] == ARGV[4] and redis.call("HLEN", KEYS[1]) == 4 then
    return "RETIRED"
end
local parts = tonumber(ARGV[5])
if values[1] ~= "PUBLISHING" or values[2] ~= ARGV[1] or values[5] or redis.call("HLEN", KEYS[1]) > parts + 4 then
    return "CONFLICT"
end
if ARGV[6] == "0" then
    return "PUBLISHING"
end
for _, field in ipairs(redis.call("HKEYS", KEYS[1])) do
    if field ~= "state" and field ~= "manifest" and field ~= "volume" and field ~= "target" then
        local ordinal = string.sub(field, 6)
        local number = tonumber(ordinal)
        if string.sub(field, 1, 5) ~= "part:" or not number or number < 1 or number > parts or
            tostring(math.floor(number)) ~= ordinal then
            return "CONFLICT"
        end
    end
end
redis.call("HSET", KEYS[1], "state", "RETIRED", "seal", ARGV[4])
for part = 1, parts do
    redis.call("HDEL", KEYS[1], "part:" .. part)
end
redis.call("HDEL", KEYS[1], "manifest")
redis.call("PERSIST", KEYS[1])
return "RETIRED"
`)

// Retire 业务作用：收口原卷上的未完成发布，在目标实际缺席时永久退役原上传身份。
// 参数说明：
// - ctx：等待在途发布退出、查证目标及保存退役结果的共同期限。
// - plan：宿主已授权退役的原上传计划。
// 返回：原计划已持久退役时成功；目标存在或权威不符时保留原分片和恢复责任。
func (p *NFSChunkPublisher) Retire(ctx context.Context, plan NFSChunkPlan) error {
	if p == nil || ctx == nil || !p.sessions.acceptsPlan(plan) {
		return chunkErr("NFS 退役计划无效")
	}
	// 原卷的退役需要排他权，保证已接纳的发布先实际退出，迟到发布由持久退役状态拒绝。
	authority, err := p.lockVolume(ctx, true)
	if err != nil {
		return err
	}
	defer authority.Close()
	name := strings.TrimPrefix(plan.key, nfsChunkUploadKeyPrefix)
	target := path.Join(plan.spec.TargetDir, name)
	local, err := filepath.Localize(target)
	if err != nil {
		return chunkErr("NFS 退役目标无效")
	}
	seal := sha256.Sum256([]byte(plan.manifest))
	status, err := p.retirementState(ctx, plan, target, hex.EncodeToString(seal[:]), "0")
	if err != nil || status == "RETIRED" {
		return err
	}
	// 即使已有文件尚未写入 Redis 完成回执，也保留其原计划供完成查证。
	if _, err := p.root.Lstat(local); !errors.Is(err, os.ErrNotExist) {
		return chunkErr("NFS 退役无法确认原目标缺席")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err = p.retirementState(ctx, plan, target, hex.EncodeToString(seal[:]), "1")
	return err
}

// retirementState 业务作用：在原卷锁持有期间复验或持久提交原上传的退役资格。
// 参数说明：
// - ctx：同源 Redis 查询或提交的期限。
// - plan：初始上传的原业务声明。
// - target：原卷中已冻结的物理相对路径。
// - seal：原计划的固定摘要。
// - confirm：已有物理缺席证据时传 1，仅复验资格时传 0。
// 返回：确切原状态或退役结果，响应不明时保留原身份供后续查证。
func (p *NFSChunkPublisher) retirementState(ctx context.Context, plan NFSChunkPlan, target, seal, confirm string) (string, error) {
	result, err := retireNFSChunkPublication.Run(ctx, p.sessions.store.client, []string{plan.key},
		plan.manifest, p.volumeID, target, seal, len(plan.spec.Parts), confirm).Text()
	if err != nil {
		return "", cacheErr("NFS 退役结果未确认: %v", err)
	}
	if result == "RETIRED" || (result == "PUBLISHING" && confirm == "0") {
		return result, nil
	}
	return "", chunkErr("NFS 原发布状态或卷证据无法退役")
}
