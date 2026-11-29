package naobject

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/redis/go-redis/v9"
)

const (
	s3MultipartKeyPrefix      = "naobject:s3:multipart:"
	s3MultipartSealMetadata   = "nasa-multipart-plan"
	s3MultipartSHA256Metadata = "nasa-object-sha256"
	s3MultipartMaxPartBytes   = 5 << 30
)

var (
	// ErrS3MultipartPlan 表示计划字段、分片数据或后端配置不具备受理资格。
	ErrS3MultipartPlan = errors.New("naobject: invalid S3 multipart plan")
	// ErrS3MultipartConflict 表示持久上传身份已绑定其它计划或不能接受该动作。
	ErrS3MultipartConflict = errors.New("naobject: S3 multipart plan conflict")
	// ErrS3MultipartUnknown 表示现有证据不足以确认远端会话或对象的结局。
	ErrS3MultipartUnknown = errors.New("naobject: S3 multipart outcome unknown")
)

// S3MultipartPart 固定序号上的正文长度和 SHA-256。
type S3MultipartPart struct {
	Bytes  int64
	SHA256 [32]byte
}

// S3MultipartPlanSpec 声明一次已授权的租户上传。Parts 按从 1 开始的物理序号排列。
type S3MultipartPlanSpec struct {
	TenantID    string
	UploadID    string
	Filename    string
	Parts       []S3MultipartPart
	TotalSHA256 [32]byte
}

// S3MultipartSessionOptions 绑定持久缓存命名空间与独占的 S3 bucket 前缀，并限制上传容量。
type S3MultipartSessionOptions struct {
	Namespace      string
	Bucket         string
	Prefix         ObjectKey
	MaxParts       int32
	MaxPartBytes   int64
	MaxObjectBytes int64
}

// S3MultipartPlan 固定同一物理目标、租户和原分片声明，可由各副本从相同声明重建。
type S3MultipartPlan struct {
	backend string
	key     string
	seal    string
	object  ObjectKey
	spec    S3MultipartPlanSpec
	bytes   int64
	maxPart int64
}

// S3MultipartUpload 定位一个确认存在的远端分片会话。
type S3MultipartUpload struct {
	Key      ObjectKey
	UploadID string
}

// S3MultipartSessions 使用同一持久 Redis 和 S3 后端管理隔离的分片会话。
type S3MultipartSessions struct {
	store   *RedisChunkStore
	client  *s3.Client
	options S3MultipartSessionOptions
	backend string
}

// NewS3MultipartSessions 业务作用：固定各副本持有的后端、独占前缀和容量边界。
// 参数说明：
// - store：持久 Redis 来源，须在上传存续期内保留会话。
// - client：由宿主配置认证、端点及传输期限的 S3 客户端。
// - options：该业务存储的命名空间、目标与资源上限。
// 返回：可以创建和核对同一计划的入口，配置无效时拒绝。
func NewS3MultipartSessions(store *RedisChunkStore, client *s3.Client, options S3MultipartSessionOptions) (*S3MultipartSessions, error) {
	if store == nil || store.client == nil || client == nil ||
		!validChunkIdentity(options.Namespace) || !validObjectBucket(options.Bucket) || options.Prefix.String() == "" ||
		options.MaxParts < 1 || options.MaxParts > s3MaxUploadParts ||
		options.MaxPartBytes < 1 || options.MaxPartBytes > s3MultipartMaxPartBytes || options.MaxObjectBytes < 1 {
		return nil, ErrS3MultipartPlan
	}
	configuration := client.Options()
	endpoint := aws.ToString(configuration.BaseEndpoint)
	if !validObjectRegion(configuration.Region) {
		return nil, ErrS3MultipartPlan
	}
	if endpoint != "" {
		if _, err := objectBucketEndpoint(endpoint, options.Bucket); err != nil {
			return nil, ErrS3MultipartPlan
		}
	}
	physical := struct {
		Namespace string
		Endpoint  string
		Bucket    string
		Region    string
		PathStyle bool
		Prefix    string
	}{
		Namespace: options.Namespace,
		Endpoint:  endpoint,
		Bucket:    options.Bucket,
		Region:    configuration.Region,
		PathStyle: configuration.UsePathStyle,
		Prefix:    options.Prefix.String(),
	}
	identity, err := json.Marshal(physical)
	if err != nil {
		return nil, ErrS3MultipartPlan
	}
	return &S3MultipartSessions{
		store:   store,
		client:  client,
		options: options,
		backend: string(identity),
	}, nil
}

// NewPlan 业务作用：校验并冻结受信租户的目标对象、每片限制与整对象摘要。
// 参数说明：
// - spec：由宿主授权的租户和上传身份、原文件名、分片与整体 SHA-256。
// 返回：可在同一配置的副本重建的稳定原计划，身份、路径或字节边界无效时拒绝。
func (s *S3MultipartSessions) NewPlan(spec S3MultipartPlanSpec) (S3MultipartPlan, error) {
	if s == nil || s.store == nil || !validChunkIdentity(spec.TenantID) || !validChunkIdentity(spec.UploadID) ||
		spec.Filename == "" || len(spec.Filename) > 255 || strings.ContainsAny(spec.Filename, "/\\") ||
		len(spec.Parts) < 1 || len(spec.Parts) > int(s.options.MaxParts) || spec.TotalSHA256 == ([32]byte{}) {
		return S3MultipartPlan{}, ErrS3MultipartPlan
	}
	var total, maxPart int64
	for index, part := range spec.Parts {
		if part.Bytes < 1 || part.Bytes > s.options.MaxPartBytes || part.Bytes > math.MaxInt64-total ||
			(index != len(spec.Parts)-1 && part.Bytes < minimum) || part.SHA256 == ([32]byte{}) {
			return S3MultipartPlan{}, ErrS3MultipartPlan
		}
		total += part.Bytes
		maxPart = max(maxPart, part.Bytes)
	}
	if total > s.options.MaxObjectBytes {
		return S3MultipartPlan{}, ErrS3MultipartPlan
	}

	// 缓存定位仅依赖原租户、会话和业务命名空间，换后端或改计划仍命中原记录。
	session := sha256.Sum256([]byte(s.options.Namespace + "\x00" + spec.TenantID + "\x00" + spec.UploadID))
	identity := hex.EncodeToString(session[:])
	object, err := NewObjectKey(s.options.Prefix.String() + "/" + identity + "/" + spec.Filename)
	if err != nil {
		return S3MultipartPlan{}, ErrS3MultipartPlan
	}
	spec.Parts = append([]S3MultipartPart(nil), spec.Parts...)
	manifest, err := json.Marshal(spec)
	if err != nil {
		return S3MultipartPlan{}, ErrS3MultipartPlan
	}
	digest := sha256.Sum256([]byte(s.backend + "\x00" + string(manifest)))
	return S3MultipartPlan{
		backend: s.backend,
		key:     s3MultipartKeyPrefix + identity,
		seal:    hex.EncodeToString(digest[:]),
		object:  object,
		spec:    spec,
		bytes:   total,
		maxPart: maxPart,
	}, nil
}

var reserveS3MultipartCreate = redis.NewScript(`
local seal = redis.call("HGET", KEYS[1], "seal")
if not seal then
    if redis.call("HLEN", KEYS[1]) ~= 0 then
        return {"CONFLICT"}
    end
    redis.call("HSET", KEYS[1], "seal", ARGV[1], "object", ARGV[2], "state", "RESERVED")
    return {"RESERVED"}
end
if seal ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return {"CONFLICT"}
end
local state = redis.call("HGET", KEYS[1], "state")
if state == "RESERVED" and redis.call("HLEN", KEYS[1]) == 3 then
    return {"RESERVED"}
end
if state == "CREATING" then
    local creator = redis.call("HGET", KEYS[1], "creator")
    if not creator or string.len(creator) ~= 32 then
        return {"CONFLICT"}
    end
    return {"LOOKUP"}
end
local upload = redis.call("HGET", KEYS[1], "upload")
if state == "ACTIVE" and upload then
    return {"ACTIVE", upload}
end
if state == "REVIEW" then
    return {"REVIEW"}
end
return {"CONFLICT"}
`)

// 原预约可以由任一副本领取，进入 CREATING 后仅实际原领取调用允许出站。
var claimS3MultipartCreate = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return {"CONFLICT"}
end
local state = redis.call("HGET", KEYS[1], "state")
if state == "RESERVED" and redis.call("HLEN", KEYS[1]) == 3 then
    redis.call("HSET", KEYS[1], "state", "CREATING", "creator", ARGV[3])
    return {"CREATE"}
end
if state == "CREATING" then
    local creator = redis.call("HGET", KEYS[1], "creator")
    if not creator or string.len(creator) ~= 32 then
        return {"CONFLICT"}
    end
    if creator == ARGV[3] then
        return {"CREATE"}
    end
    return {"LOOKUP"}
end
local upload = redis.call("HGET", KEYS[1], "upload")
if state == "ACTIVE" and upload then
    return {"ACTIVE", upload}
end
if state == "REVIEW" then
    return {"REVIEW"}
end
return {"CONFLICT"}
`)

var confirmS3MultipartCreate = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return 0
end
local state = redis.call("HGET", KEYS[1], "state")
local creator = redis.call("HGET", KEYS[1], "creator")
if state == "CREATING" and creator and string.len(creator) == 32 then
    redis.call("HSET", KEYS[1], "state", "ACTIVE", "upload", ARGV[3])
    redis.call("HDEL", KEYS[1], "creator")
    return 1
end
if state == "ACTIVE" and redis.call("HGET", KEYS[1], "upload") == ARGV[3] then
    return 1
end
return 0
`)

// 同一独占目标出现多个远端上传时封住原创建资格，候选后来减少也无法证明原归属。
var requireS3MultipartReview = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return 0
end
local state = redis.call("HGET", KEYS[1], "state")
if state == "CREATING" or state == "ACTIVE" or state == "REVIEW" then
    redis.call("HSET", KEYS[1], "state", "REVIEW")
    return 1
end
return 0
`)

// Begin 业务作用：先持久预约目标，再领取一次创建权；远端回包丢失时查回原 uploadId。
// 参数说明：
// - ctx：本次 Redis 和 S3 调用的共同期限。
// - plan：从受信租户的原声明重建的冻结计划。
// 返回：已确认的原对象和 uploadId。存在计划冲突或无法证明远端归属时保持原责任。
func (s *S3MultipartSessions) Begin(ctx context.Context, plan S3MultipartPlan) (S3MultipartUpload, error) {
	if !s.acceptsMultipartPlan(plan) {
		return S3MultipartUpload{}, ErrS3MultipartPlan
	}
	var creator [16]byte
	if _, err := rand.Read(creator[:]); err != nil {
		return S3MultipartUpload{}, fmt.Errorf("%w: 创建权随机源: %w", ErrS3MultipartUnknown, err)
	}

	// 先冻结计划和目标，预约回包丢失仍不能向 S3 发送；领取和退役随后在同一键上互斥。
	object := plan.object.String()
	reply, err := reserveS3MultipartCreate.Run(ctx, s.store.client, []string{plan.key}, plan.seal, object).StringSlice()
	if err != nil {
		return S3MultipartUpload{}, fmt.Errorf("%w: 预约原目标: %w", ErrS3MultipartUnknown, err)
	}
	if len(reply) == 0 {
		return S3MultipartUpload{}, ErrS3MultipartUnknown
	}
	if reply[0] == "RESERVED" {
		// 只有明确取得一次创建权才出站，领取结果未知时后来副本只能查证。
		reply, err = claimS3MultipartCreate.Run(ctx, s.store.client, []string{plan.key},
			plan.seal, object, hex.EncodeToString(creator[:])).StringSlice()
		if err != nil {
			return S3MultipartUpload{}, fmt.Errorf("%w: 读取创建权: %w", ErrS3MultipartUnknown, err)
		}
		if len(reply) == 0 {
			return S3MultipartUpload{}, ErrS3MultipartUnknown
		}
	}

	var uploadID string
	switch reply[0] {
	case "CREATE":
		uploadID, err = s.createMultipart(ctx, plan)
	case "LOOKUP":
		uploadID, err = s.findMultipart(ctx, plan)
	case "ACTIVE":
		if len(reply) != 2 || !validS3MultipartUploadID(reply[1]) {
			return S3MultipartUpload{}, ErrS3MultipartUnknown
		}
		return S3MultipartUpload{
			Key:      plan.object,
			UploadID: reply[1],
		}, nil
	case "CONFLICT":
		return S3MultipartUpload{}, ErrS3MultipartConflict
	case "REVIEW":
		return S3MultipartUpload{}, ErrS3MultipartUnknown
	default:
		return S3MultipartUpload{}, ErrS3MultipartUnknown
	}
	if err != nil {
		return S3MultipartUpload{}, err
	}

	// 先确认持久 uploadId 再交付调用方，换副本或缓存回包丢失后仍采用原远端会话。
	saved, err := confirmS3MultipartCreate.Run(ctx, s.store.client, []string{plan.key},
		plan.seal, plan.object.String(), uploadID).Int()
	if err != nil {
		return S3MultipartUpload{}, fmt.Errorf("%w: 保存原 uploadId: %w", ErrS3MultipartUnknown, err)
	}
	if saved != 1 {
		return S3MultipartUpload{}, ErrS3MultipartConflict
	}
	return S3MultipartUpload{
		Key:      plan.object,
		UploadID: uploadID,
	}, nil
}

// acceptsMultipartPlan 业务作用：拒绝跨物理存储和当前容量边界借用分片计划。
// 参数说明：
// - plan：接收或恢复调用提供的原上传计划。
// 返回：同一物理后端且仍满足当前容量限制时为真。
func (s *S3MultipartSessions) acceptsMultipartPlan(plan S3MultipartPlan) bool {
	return s != nil && s.store != nil && plan.backend == s.backend && plan.seal != "" &&
		plan.bytes <= s.options.MaxObjectBytes && plan.maxPart <= s.options.MaxPartBytes &&
		len(plan.spec.Parts) <= int(s.options.MaxParts)
}

// createMultipart 业务作用：用独占创建权发送唯一一次建会话请求。
// 参数说明：
// - ctx：远端请求期限。
// - plan：持久登记并取得创建权的原上传计划。
// 返回：原 bucket 和对象 key 已确认时交付 uploadId，回包不完整时保留未知。
func (s *S3MultipartSessions) createMultipart(ctx context.Context, plan S3MultipartPlan) (string, error) {
	// 创建在 S3 没有通用幂等键，由持久创建权限制为一次实际申请。
	result, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:            aws.String(s.options.Bucket),
		Key:               aws.String(plan.object.String()),
		ChecksumAlgorithm: s3types.ChecksumAlgorithmSha256,
		ChecksumType:      s3types.ChecksumTypeComposite,
		Metadata: map[string]string{
			s3MultipartSealMetadata:   plan.seal,
			s3MultipartSHA256Metadata: hex.EncodeToString(plan.spec.TotalSHA256[:]),
		},
	}, func(options *s3.Options) {
		options.Retryer = aws.NopRetryer{}
	})
	if err != nil {
		return "", fmt.Errorf("%w: S3 创建回执: %w", ErrS3MultipartUnknown, err)
	}
	if aws.ToString(result.Bucket) != s.options.Bucket || aws.ToString(result.Key) != plan.object.String() ||
		!validS3MultipartUploadID(aws.ToString(result.UploadId)) {
		return "", ErrS3MultipartUnknown
	}
	return *result.UploadId, nil
}

// findMultipart 业务作用：用独占远端目标查证已申请或已创建但回包丢失的上传。
// 参数说明：
// - ctx：远端只读核对的调用期限。
// - plan：原持久创建记录绑定的对象定位。
// 返回：唯一精确匹配的 uploadId。记录缺失、候选冲突或列表不完整时保持未知。
func (s *S3MultipartSessions) findMultipart(ctx context.Context, plan S3MultipartPlan) (string, error) {
	object := plan.object.String()
	candidates, truncated, err := s.listMultipartCandidates(ctx, object)
	if err != nil {
		return "", err
	}
	var selected string
	for _, upload := range candidates {
		if aws.ToString(upload.Key) != object {
			continue
		}
		// 多个远端候选否定原独占假设。先持久保留冲突，再退回未知。候选后续减少不恢复准入。
		uploadID := aws.ToString(upload.UploadId)
		if selected != "" {
			_, err := requireS3MultipartReview.Run(ctx, s.store.client, []string{plan.key}, plan.seal, object).Int()
			if err != nil {
				return "", fmt.Errorf("%w: 保存 S3 创建冲突: %w", ErrS3MultipartUnknown, err)
			}
			return "", ErrS3MultipartUnknown
		}
		if !validS3MultipartUploadID(uploadID) {
			return "", ErrS3MultipartUnknown
		}
		selected = uploadID
	}
	if selected == "" || truncated {
		return "", ErrS3MultipartUnknown
	}
	return selected, nil
}

// listMultipartCandidates 业务作用：获得同一 bucket 和原对象前缀下的有界候选列表。
// 参数说明：
// - ctx：该次真实查询的期限。
// - object：原计划固定的目标 key。
// 返回：候选及服务端截断标记；响应身份错误或证据不完整时报告未知。
func (s *S3MultipartSessions) listMultipartCandidates(ctx context.Context, object string) ([]s3types.MultipartUpload, bool, error) {
	result, err := s.client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{
		Bucket:     aws.String(s.options.Bucket),
		Prefix:     aws.String(object),
		MaxUploads: aws.Int32(2),
	})
	if err != nil {
		return nil, false, fmt.Errorf("%w: S3 上传会话查询: %w", ErrS3MultipartUnknown, err)
	}
	if aws.ToString(result.Bucket) != s.options.Bucket || result.IsTruncated == nil || len(result.Uploads) > 2 {
		return nil, false, ErrS3MultipartUnknown
	}
	return result.Uploads, *result.IsTruncated, nil
}

// validS3MultipartUploadID 业务作用：限制存入会话记录的远端不透明定位值。
// 参数说明：
// - value：S3 创建或列表返回的原 uploadId。
// 返回：已提供且能在有界缓存记录中保留时为真。
func validS3MultipartUploadID(value string) bool {
	return value != "" && len(value) <= 4096 && !strings.ContainsRune(value, '\x00')
}
