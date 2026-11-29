package naobject

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/redis/go-redis/v9"
)

const (
	s3MultipartPartReceiptPrefix = "part:"
	s3MultipartPartAttemptPrefix = "writing:"
)

// S3MultipartPartReceipt 保存已实际确认的分片号及对应 S3 ETag。
type S3MultipartPartReceipt struct {
	Number int32
	ETag   string
}

// 只有原会话活跃且尚无回执或在途分片时才授予该序号的一次上载权。
var reserveS3MultipartPart = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return {"CONFLICT"}
end
local upload = redis.call("HGET", KEYS[1], "upload")
if redis.call("HGET", KEYS[1], "state") ~= "ACTIVE" or not upload then
    return {"CONFLICT"}
end
local part = redis.call("HGET", KEYS[1], ARGV[3])
local writing = redis.call("HGET", KEYS[1], ARGV[4])
if part then
    if writing then
        return {"CONFLICT"}
    end
    return {"SAVED", part}
end
if writing then
    if string.len(writing) ~= 32 then
        return {"CONFLICT"}
    end
    if writing == ARGV[5] then
        return {"WRITE", upload}
    end
    return {"LOOKUP", upload}
end
redis.call("HSET", KEYS[1], ARGV[4], ARGV[5])
return {"WRITE", upload}
`)

// 同次保存已确认回执并移除在途标记。已确认回执只能采用原 ETag。
var confirmS3MultipartPart = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] or
    redis.call("HGET", KEYS[1], "state") ~= "ACTIVE" or redis.call("HGET", KEYS[1], "upload") ~= ARGV[3] then
    return 0
end
local part = redis.call("HGET", KEYS[1], ARGV[4])
local writing = redis.call("HGET", KEYS[1], ARGV[5])
if part then
    if not writing and part == ARGV[6] then
        return 1
    end
    return 0
end
if not writing or string.len(writing) ~= 32 then
    return 0
end
redis.call("HSET", KEYS[1], ARGV[4], ARGV[6])
redis.call("HDEL", KEYS[1], ARGV[5])
return 1
`)

// PutPart 业务作用：为原 multipart 会话确认一个冻结分片，回包丢失时核对远端实际片。
// 参数说明：
// - ctx：本次缓存和 S3 操作的共同期限。
// - plan：已由 Begin 确认原 uploadId 的上传计划。
// - number：从 1 开始的原计划片号。
// - body：该片原字节。调用期间宿主须保持内容稳定。
// 返回：正文与计划相符且取得持久 ETag 时交付回执。缺失或未知的远端事实保留原尝试。
func (s *S3MultipartSessions) PutPart(ctx context.Context, plan S3MultipartPlan, number int32, body []byte) (S3MultipartPartReceipt, error) {
	if !s.acceptsMultipartPlan(plan) || number < 1 || int(number) > len(plan.spec.Parts) {
		return S3MultipartPartReceipt{}, ErrS3MultipartPlan
	}
	if err := ctx.Err(); err != nil {
		return S3MultipartPartReceipt{}, err
	}
	part := plan.spec.Parts[number-1]
	if int64(len(body)) != part.Bytes || sha256.Sum256(body) != part.SHA256 {
		// 先验证原字节，冲突内容不能取得写权或替换远端原片。
		return S3MultipartPartReceipt{}, ErrS3MultipartPlan
	}
	var attempt [16]byte
	if _, err := rand.Read(attempt[:]); err != nil {
		return S3MultipartPartReceipt{}, fmt.Errorf("%w: 分片随机源: %w", ErrS3MultipartUnknown, err)
	}
	ordinal := strconv.FormatInt(int64(number), 10)
	field := s3MultipartPartReceiptPrefix + ordinal
	writing := s3MultipartPartAttemptPrefix + ordinal
	object := plan.object.String()
	// 先登记已取得的序号写权，另一个副本只能查证相同 uploadId 的原片。
	reply, err := reserveS3MultipartPart.Run(ctx, s.store.client, []string{plan.key},
		plan.seal, object, field, writing, hex.EncodeToString(attempt[:])).StringSlice()
	if err != nil {
		return S3MultipartPartReceipt{}, fmt.Errorf("%w: 确认分片写权: %w", ErrS3MultipartUnknown, err)
	}
	if len(reply) == 1 && reply[0] == "CONFLICT" {
		return S3MultipartPartReceipt{}, ErrS3MultipartConflict
	}
	if len(reply) != 2 {
		return S3MultipartPartReceipt{}, ErrS3MultipartUnknown
	}
	if reply[0] == "SAVED" && validS3ETag(reply[1]) {
		return S3MultipartPartReceipt{
			Number: number,
			ETag:   reply[1],
		}, nil
	}
	uploadID := reply[1]
	if !validS3MultipartUploadID(uploadID) {
		return S3MultipartPartReceipt{}, ErrS3MultipartUnknown
	}
	checksum := base64.StdEncoding.EncodeToString(part.SHA256[:])
	var tag string
	switch reply[0] {
	case "WRITE":
		tag, err = s.writeMultipartPart(ctx, object, uploadID, number, body, checksum)
	case "LOOKUP":
		tag, err = s.findMultipartPart(ctx, object, uploadID, number, part.Bytes, checksum)
	default:
		return S3MultipartPartReceipt{}, ErrS3MultipartUnknown
	}
	if err != nil {
		return S3MultipartPartReceipt{}, err
	}

	// 保存位置、会话与远端校验后的 ETag 再确认分片，恢复不需要再次覆盖已存在的片。
	saved, err := confirmS3MultipartPart.Run(ctx, s.store.client, []string{plan.key},
		plan.seal, object, uploadID, field, writing, tag).Int()
	if err != nil {
		return S3MultipartPartReceipt{}, fmt.Errorf("%w: 保存分片回执: %w", ErrS3MultipartUnknown, err)
	}
	if saved != 1 {
		return S3MultipartPartReceipt{}, ErrS3MultipartConflict
	}
	return S3MultipartPartReceipt{
		Number: number,
		ETag:   tag,
	}, nil
}

// writeMultipartPart 业务作用：在原上载权内提交指定原片，由 S3 实际校验 SHA-256。
// 参数说明：
// - ctx：远端传输期限。
// - object：固定对象 key。
// - uploadID：原会话的 S3 uploadId。
// - number：从 1 开始的原片号。
// - body：已核对长度和摘要的原字节。
// - checksum：与发送原片对应的 Base64 SHA-256。
// 返回：S3 明确确认该 SHA-256 和有效 ETag 时交付原 ETag，未知时保留原尝试。
func (s *S3MultipartSessions) writeMultipartPart(ctx context.Context, object, uploadID string, number int32, body []byte, checksum string) (string, error) {
	// 模糊结果由原远端会话查证。关闭 SDK 隐式重投以免改变已接收片的回执。
	result, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:            aws.String(s.options.Bucket),
		Key:               aws.String(object),
		UploadId:          aws.String(uploadID),
		PartNumber:        aws.Int32(number),
		Body:              bytes.NewReader(body),
		ContentLength:     aws.Int64(int64(len(body))),
		ChecksumAlgorithm: s3types.ChecksumAlgorithmSha256,
		ChecksumSHA256:    aws.String(checksum),
	}, func(options *s3.Options) {
		options.Retryer = aws.NopRetryer{}
	})
	if err != nil {
		return "", fmt.Errorf("%w: S3 分片回执: %w", ErrS3MultipartUnknown, err)
	}
	if aws.ToString(result.ChecksumSHA256) != checksum || !validS3ETag(aws.ToString(result.ETag)) {
		return "", ErrS3MultipartUnknown
	}
	return *result.ETag, nil
}

// findMultipartPart 业务作用：只读查证同一 uploadId 和原序号的实际分片。
// 参数说明：
// - ctx：远端查询期限。
// - object：固定对象 key。
// - uploadID：持久上传绑定的原 S3 uploadId。
// - number：需要证明存在的原片号。
// - length：该片冻结的准确字节数。
// - checksum：该片冻结的 Base64 SHA-256。
// 返回：真实片号、长度及 SHA-256 都一致时返回 ETag；证据缺失或不一致时保持未知。
func (s *S3MultipartSessions) findMultipartPart(ctx context.Context, object, uploadID string, number int32, length int64, checksum string) (string, error) {
	marker := strconv.FormatInt(int64(number)-1, 10)
	result, err := s.client.ListParts(ctx, &s3.ListPartsInput{
		Bucket:           aws.String(s.options.Bucket),
		Key:              aws.String(object),
		UploadId:         aws.String(uploadID),
		PartNumberMarker: aws.String(marker),
		MaxParts:         aws.Int32(1),
	})
	if err != nil {
		return "", fmt.Errorf("%w: S3 分片查证: %w", ErrS3MultipartUnknown, err)
	}
	if aws.ToString(result.Bucket) != s.options.Bucket || aws.ToString(result.Key) != object ||
		aws.ToString(result.UploadId) != uploadID || len(result.Parts) != 1 {
		return "", ErrS3MultipartUnknown
	}
	part := result.Parts[0]
	if aws.ToInt32(part.PartNumber) != number || aws.ToInt64(part.Size) != length ||
		aws.ToString(part.ChecksumSHA256) != checksum || !validS3ETag(aws.ToString(part.ETag)) {
		return "", ErrS3MultipartUnknown
	}
	return *part.ETag, nil
}

// validS3ETag 业务作用：保证保存的原远端 ETag 适合复用为同一分片的回执。
// 参数说明：
// - tag：实际 S3 响应返回的 ETag。
// 返回：非空、有界且无控制分隔符时为真。
func validS3ETag(tag string) bool {
	return tag != "" && len(tag) <= 1024 && !strings.ContainsAny(tag, "\x00\r\n")
}
