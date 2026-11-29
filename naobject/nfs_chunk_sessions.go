package naobject

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

// NFSChunkPart 固定一个序号上的正文长度与 SHA-256。
type NFSChunkPart struct {
	Bytes  int64
	SHA256 [32]byte
}

// NFSChunkPlanSpec 声明受信租户的一次上传及其完整文件约束。Parts 按从 1 开始的物理序号排列。
type NFSChunkPlanSpec struct {
	TenantID    string
	UploadID    string
	Filename    string
	TargetDir   string
	Parts       []NFSChunkPart
	TotalSHA256 [32]byte
}

// NFSChunkPlan 固定用于上传和恢复的独立会话计划。可在配置相同的副本间用原声明重建。
type NFSChunkPlan struct {
	namespace string
	key       string
	manifest  string
	total     int64
	maxPart   int64
	spec      NFSChunkPlanSpec
}

// NFSChunkSessionsOptions 固定同一业务存储命名空间的分片容量与保留期。
type NFSChunkSessionsOptions struct {
	Namespace      string
	MaxParts       int32
	MaxPartBytes   int64
	MaxObjectBytes int64
	Retention      time.Duration
}

// NFSChunkSessions 管理按存储、租户和上传身份隔离的 Redis 分片状态。
type NFSChunkSessions struct {
	store   *RedisChunkStore
	options NFSChunkSessionsOptions
}

// NewNFSChunkSessions 业务作用：固定各副本共用的持久分片命名空间、字节限制和保留期。
// 参数说明：
// - store：宿主已准备的 Redis 分片缓存，连接生命周期由宿主负责。
// - options：实际业务存储的命名空间及允许的分片与对象上限。
// 返回：可接受原计划的分片会话入口；缺失缓存、容量或保留期时拒绝。
func NewNFSChunkSessions(store *RedisChunkStore, options NFSChunkSessionsOptions) (*NFSChunkSessions, error) {
	if store == nil || store.client == nil || !validNFSChunkIdentity(options.Namespace) ||
		options.MaxParts <= 0 || options.MaxPartBytes <= 0 || options.MaxObjectBytes <= 0 ||
		options.Retention < time.Millisecond || options.Retention%time.Millisecond != 0 {
		return nil, chunkErr("NFS 分片会话配置无效")
	}
	return &NFSChunkSessions{
		store:   store,
		options: options,
	}, nil
}

// NewPlan 业务作用：冻结同一租户、上传和目标的分片边界，供不同副本对照同一持久计划。
// 参数说明：
// - spec：宿主授权的租户、上传身份、相对目标目录、原文件名及每片和完整对象摘要。
// 返回：在引用原声明时可重建的不可变计划；路径、身份、容量或片布局非法时拒绝。
func (s *NFSChunkSessions) NewPlan(spec NFSChunkPlanSpec) (NFSChunkPlan, error) {
	if s == nil || s.store == nil || !validNFSChunkIdentity(spec.TenantID) || !validNFSChunkIdentity(spec.UploadID) ||
		spec.Filename == "." || !fs.ValidPath(spec.Filename) || strings.ContainsAny(spec.Filename, "/\\\x00") ||
		len(spec.Filename) > 255 || !fs.ValidPath(spec.TargetDir) || strings.ContainsAny(spec.TargetDir, "\\\x00") ||
		len(spec.TargetDir) > 4096 || len(spec.Parts) == 0 || len(spec.Parts) > int(s.options.MaxParts) {
		return NFSChunkPlan{}, chunkErr("NFS 上传计划的身份、路径或分片数无效")
	}
	var total, maxPart int64
	for _, part := range spec.Parts {
		if part.Bytes < 0 || part.Bytes > s.options.MaxPartBytes || part.Bytes > math.MaxInt64-total {
			return NFSChunkPlan{}, chunkErr("NFS 上传计划的分片长度无效")
		}
		total += part.Bytes
		maxPart = max(maxPart, part.Bytes)
	}
	if total > s.options.MaxObjectBytes {
		return NFSChunkPlan{}, chunkErr("NFS 上传计划超出对象容量")
	}
	spec.Parts = append([]NFSChunkPart(nil), spec.Parts...)
	manifest, err := json.Marshal(spec)
	if err != nil {
		return NFSChunkPlan{}, chunkErr("NFS 上传计划无法编码")
	}
	// 键只由原存储、租户和上传身份派生，让合同漂移命中原行并被拒绝。
	identity := sha256.Sum256([]byte(s.options.Namespace + "\x00" + spec.TenantID + "\x00" + spec.UploadID))
	return NFSChunkPlan{
		namespace: s.options.Namespace,
		key:       nfsChunkUploadKeyPrefix + hex.EncodeToString(identity[:]),
		manifest:  string(manifest),
		total:     total,
		maxPart:   maxPart,
		spec:      spec,
	}, nil
}

const nfsChunkSessionKeyPrefix = "part:"

var putNFSSessionChunk = redis.NewScript(`
local manifest = redis.call("HGET", KEYS[1], "manifest")
if manifest then
    if manifest ~= ARGV[1] then
        return "CONFLICT"
    end
    if redis.call("HGET", KEYS[1], "state") ~= "UPLOADING" then
        return "STATE"
    end
    local existing = redis.call("HGET", KEYS[1], ARGV[2])
    if existing then
        if existing == ARGV[3] then
            return "DUPLICATE"
        end
        return "PART"
    end
    redis.call("HSET", KEYS[1], ARGV[2], ARGV[3])
else
    if redis.call("HLEN", KEYS[1]) ~= 0 then
        return "STATE"
    end
    redis.call("HSET", KEYS[1], "manifest", ARGV[1], "state", "UPLOADING", ARGV[2], ARGV[3])
end
redis.call("PEXPIRE", KEYS[1], ARGV[4])
return "SAVED"
`)

var readNFSSessionParts = redis.NewScript(`
local manifest = redis.call("HGET", KEYS[1], "manifest")
if not manifest then
    if redis.call("HLEN", KEYS[1]) == 0 then
        return {"ABSENT"}
    end
    return {"STATE"}
end
if manifest ~= ARGV[1] then
    return {"CONFLICT"}
end
if redis.call("HGET", KEYS[1], "state") ~= "UPLOADING" or redis.call("HLEN", KEYS[1]) > tonumber(ARGV[2]) + 2 then
    return {"STATE"}
end
local result = {"OK"}
for _, field in ipairs(redis.call("HKEYS", KEYS[1])) do
    if field ~= "manifest" and field ~= "state" then
        table.insert(result, field)
    end
end
return result
`)

// Put 业务作用：按固定租户和上传计划确认一个实际分片，允许原字节在未知回执后重投。
// 参数说明：
// - ctx：本次物理缓存操作的范围。
// - plan：由同一存储命名空间冻结的上传计划。
// - number：从 1 开始的实际片号。
// - body：该序号的原分片字节。
// 返回：写入或重复确认时成功；计划、当前状态或摘要不符时拒绝，网络失败保留原尝试责任。
func (s *NFSChunkSessions) Put(ctx context.Context, plan NFSChunkPlan, number int32, body []byte) error {
	if !s.acceptsPlan(plan) || number < 1 || int(number) > len(plan.spec.Parts) {
		return chunkErr("NFS 分片不属于当前上传计划")
	}
	part := plan.spec.Parts[number-1]
	if int64(len(body)) != part.Bytes || sha256.Sum256(body) != part.SHA256 {
		// 在写入共享缓存前同时核对长度和原内容摘要，避免占用真实序号。
		return chunkErr("NFS 分片正文与上传计划不一致")
	}
	field := nfsChunkSessionKeyPrefix + strconv.Itoa(int(number))
	outcome, err := putNFSSessionChunk.Run(ctx, s.store.client, []string{plan.key},
		plan.manifest, field, body, s.options.Retention.Milliseconds()).Text()
	if err != nil {
		return cacheErr("无法确认 NFS 会话分片写入: %v", err)
	}
	switch outcome {
	case "SAVED", "DUPLICATE":
		return nil
	case "CONFLICT", "PART", "STATE":
		return chunkErr("NFS 分片与已登记会话冲突")
	default:
		return cacheErr("NFS 会话分片回执无效")
	}
}

// Uploaded 业务作用：读取同一冻结计划已经保存的物理序号，供换副本后续传。
// 参数说明：
// - ctx：只读查询范围。
// - plan：复验租户、上传身份和计划原文的定位。
// 返回：升序序号，尚未接收首片时为空；计划冲突或缓存记录损坏时返回错误。
func (s *NFSChunkSessions) Uploaded(ctx context.Context, plan NFSChunkPlan) ([]int32, error) {
	if !s.acceptsPlan(plan) {
		return nil, chunkErr("NFS 续传计划无效")
	}
	reply, err := readNFSSessionParts.Run(ctx, s.store.client, []string{plan.key}, plan.manifest, len(plan.spec.Parts)).StringSlice()
	if err != nil {
		return nil, cacheErr("无法读取 NFS 会话分片: %v", err)
	}
	if len(reply) == 1 && reply[0] == "ABSENT" {
		return nil, nil
	}
	if len(reply) == 0 || reply[0] != "OK" {
		return nil, chunkErr("NFS 上传计划冲突或分片记录损坏")
	}
	var numbers []int32
	for _, field := range reply[1:] {
		value, hasPrefix := strings.CutPrefix(field, nfsChunkSessionKeyPrefix)
		number, valid := canonicalNFSChunkOrdinal(value)
		if !hasPrefix || !valid || int(number) > len(plan.spec.Parts) {
			return nil, chunkErr("NFS 会话包含非法分片序号")
		}
		numbers = append(numbers, number)
	}
	sort.Slice(numbers, func(i, j int) bool {
		return numbers[i] < numbers[j]
	})
	return numbers, nil
}

// acceptsPlan 业务作用：校验借入计划仍属于本存储域及当前容量。
// 参数说明：
// - plan：当前请求引用的冻结计划。
// 返回：同域且满足接收限制时为真。
func (s *NFSChunkSessions) acceptsPlan(plan NFSChunkPlan) bool {
	return s != nil && s.store != nil && plan.namespace == s.options.Namespace && plan.key != "" &&
		plan.total <= s.options.MaxObjectBytes && plan.maxPart <= s.options.MaxPartBytes &&
		len(plan.spec.Parts) <= int(s.options.MaxParts)
}

// validNFSChunkIdentity 业务作用：约束参与键派生的租户、上传或存储身份，使各层字段边界明确。
// 参数说明：
// - value：待固定的业务身份。
// 返回：非空有限 UTF-8 且没有字段分隔字节时为真。
func validNFSChunkIdentity(value string) bool {
	return value != "" && len(value) <= 256 && utf8.ValidString(value) && !strings.ContainsRune(value, '\x00')
}
