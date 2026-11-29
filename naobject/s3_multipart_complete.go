package naobject

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/redis/go-redis/v9"
)

// S3MultipartReceipt 记录已验证并发布的原对象、内容及可用的远端版本标识。
type S3MultipartReceipt struct {
	Key       ObjectKey
	Bytes     int64
	SHA256    [32]byte
	ETag      string
	VersionID string
}

// 完整序号回执先于发布资格。原发布权只能沿同一调用重读，未知发布由只读对账接管。
var reserveS3MultipartComplete = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return {"CONFLICT"}
end
local state = redis.call("HGET", KEYS[1], "state")
if state == "COMPLETE" then
    local etag = redis.call("HGET", KEYS[1], "etag")
    local version = redis.call("HGET", KEYS[1], "version")
    if etag and version then
        return {"COMPLETE", etag, version}
    end
    return {"CONFLICT"}
end
local upload = redis.call("HGET", KEYS[1], "upload")
if not upload then
    return {"CONFLICT"}
end
local count = tonumber(ARGV[3])
local publisher = redis.call("HGET", KEYS[1], "publisher")
local size = redis.call("HLEN", KEYS[1])
if state == "PUBLISHING" then
    if not publisher or string.len(publisher) ~= 32 or size ~= count + 5 then
        return {"CONFLICT"}
    end
    if publisher ~= ARGV[4] then
        return {"LOOKUP"}
    end
elseif state == "ACTIVE" then
    if size ~= count + 4 then
        return {"INCOMPLETE"}
    end
else
    return {"CONFLICT"}
end
local parts = {"SEND", upload}
for i = 1, count do
    local etag = redis.call("HGET", KEYS[1], "part:" .. i)
    if not etag or string.len(etag) == 0 or string.len(etag) > 1024 then
        return {"INCOMPLETE"}
    end
    table.insert(parts, etag)
end
if ARGV[4] == "" then
    return {"VERIFY"}
end
if state == "ACTIVE" then
    redis.call("HSET", KEYS[1], "state", "PUBLISHING", "publisher", ARGV[4])
end
return parts
`)

// 在同次确认中保存紧凑完成回执并移除原片记录，重复请求仍可读取原完成事实。
var confirmS3MultipartComplete = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return 0
end
local state = redis.call("HGET", KEYS[1], "state")
if state == "COMPLETE" then
    if redis.call("HGET", KEYS[1], "etag") == ARGV[4] and redis.call("HGET", KEYS[1], "version") == ARGV[5] then
        return 1
    end
    return 0
end
local publisher = redis.call("HGET", KEYS[1], "publisher")
if state ~= "PUBLISHING" or not publisher or string.len(publisher) ~= 32 then
    return 0
end
redis.call("HSET", KEYS[1], "state", "COMPLETE", "etag", ARGV[4], "version", ARGV[5])
redis.call("HDEL", KEYS[1], "publisher")
for i = 1, tonumber(ARGV[3]) do
    redis.call("HDEL", KEYS[1], "part:" .. i)
end
return 1
`)

// Complete 业务作用：核对原分片和整体内容，条件发布唯一 S3 对象并持久确认完成。
// 参数说明：
// - ctx：读取原正文、远端完成和核对回执的共同期限。
// - plan：各片均已确认的原计划。
// - source：首次发布使用的可顺序读取原正文，包含全部分片。已进入发布或完成时可传入 nil。
// 返回：稳定对象回执；缺片、原文不符或结果未知时保留原身份和对账责任。
func (s *S3MultipartSessions) Complete(ctx context.Context, plan S3MultipartPlan, source io.Reader) (S3MultipartReceipt, error) {
	if !s.acceptsMultipartPlan(plan) {
		return S3MultipartReceipt{}, ErrS3MultipartPlan
	}
	object := plan.object.String()
	count := len(plan.spec.Parts)
	reply, err := reserveS3MultipartComplete.Run(ctx, s.store.client, []string{plan.key}, plan.seal, object, count, "").StringSlice()
	if err != nil {
		return S3MultipartReceipt{}, fmt.Errorf("%w: 查询原完成事实: %w", ErrS3MultipartUnknown, err)
	}
	if len(reply) == 1 && reply[0] == "VERIFY" {
		// 先核对分片顺序和整对象摘要再获取发布权。正文错误不会关闭原上传。
		if err := verifyMultipartSource(ctx, plan, source); err != nil {
			return S3MultipartReceipt{}, err
		}
		var publisher [16]byte
		if _, err := rand.Read(publisher[:]); err != nil {
			return S3MultipartReceipt{}, fmt.Errorf("%w: 发布权随机源: %w", ErrS3MultipartUnknown, err)
		}
		// 原上传的完整回执和冻结状态由 Redis 同次确认，其他调用只有读回完成对象的资格。
		reply, err = reserveS3MultipartComplete.Run(ctx, s.store.client, []string{plan.key},
			plan.seal, object, count, hex.EncodeToString(publisher[:])).StringSlice()
		if err != nil {
			return S3MultipartReceipt{}, fmt.Errorf("%w: 确认原发布权: %w", ErrS3MultipartUnknown, err)
		}
	}
	if len(reply) == 0 {
		return S3MultipartReceipt{}, ErrS3MultipartUnknown
	}
	var tag, version string
	switch reply[0] {
	case "COMPLETE":
		if len(reply) != 3 || !validS3ETag(reply[1]) || !validS3VersionID(reply[2]) {
			return S3MultipartReceipt{}, ErrS3MultipartUnknown
		}
		return S3MultipartReceipt{
			Key:       plan.object,
			Bytes:     plan.bytes,
			SHA256:    plan.spec.TotalSHA256,
			ETag:      reply[1],
			VersionID: reply[2],
		}, nil
	case "SEND":
		if len(reply) != count+2 || !validS3MultipartUploadID(reply[1]) {
			return S3MultipartReceipt{}, ErrS3MultipartUnknown
		}
		tag, version, err = s.sendMultipartComplete(ctx, plan, reply[1], reply[2:])
		if err != nil {
			return S3MultipartReceipt{}, err
		}
	case "LOOKUP":
		// 读回原 key 上的业务封印和完整内容，再决定能否确认原发布。
	case "CONFLICT", "INCOMPLETE":
		return S3MultipartReceipt{}, ErrS3MultipartConflict
	default:
		return S3MultipartReceipt{}, ErrS3MultipartUnknown
	}

	receipt, err := s.verifyMultipartObject(ctx, plan, tag, version)
	if err != nil {
		return S3MultipartReceipt{}, err
	}
	// 持久确认实际对象后才释放分片回执，远端成功或查证成功与本地结果按此顺序收敛。
	saved, err := confirmS3MultipartComplete.Run(ctx, s.store.client, []string{plan.key}, plan.seal,
		object, count, receipt.ETag, receipt.VersionID).Int()
	if err != nil {
		return S3MultipartReceipt{}, fmt.Errorf("%w: 保存对象完成回执: %w", ErrS3MultipartUnknown, err)
	}
	if saved != 1 {
		return S3MultipartReceipt{}, ErrS3MultipartConflict
	}
	return receipt, nil
}

// verifyMultipartSource 业务作用：流式验证首次发布所需的原文件内容与每个冻结边界。
// 参数说明：
// - ctx：读取消费原文的期限。
// - plan：约束准确片长、片摘要与整对象摘要的计划。
// - source：从第一个分片开始的原顺序正文，阻塞读取的取消由宿主提供。
// 返回：所有片及整体摘要相符且已到达末尾时成功。
func verifyMultipartSource(ctx context.Context, plan S3MultipartPlan, source io.Reader) error {
	if source == nil {
		return ErrS3MultipartPlan
	}
	total := sha256.New()
	buffer := make([]byte, 64<<10)
	for _, part := range plan.spec.Parts {
		actual := sha256.New()
		remaining := part.Bytes
		for remaining > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			n, err := source.Read(buffer[:min(int64(len(buffer)), remaining)])
			if n > 0 {
				_, _ = actual.Write(buffer[:n])
				_, _ = total.Write(buffer[:n])
				remaining -= int64(n)
			}
			if err != nil && (err != io.EOF || remaining != 0) {
				return fmt.Errorf("%w: 读取原对象: %w", ErrS3MultipartPlan, err)
			}
			if n == 0 {
				return fmt.Errorf("%w: 读取原对象: %w", ErrS3MultipartPlan, io.ErrNoProgress)
			}
		}
		if [32]byte(actual.Sum(nil)) != part.SHA256 {
			return ErrS3MultipartPlan
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if n, err := source.Read(buffer[:1]); n != 0 || err != io.EOF || [32]byte(total.Sum(nil)) != plan.spec.TotalSHA256 {
		return ErrS3MultipartPlan
	}
	return nil
}

// sendMultipartComplete 业务作用：凭持久发布权和原序号清单执行远端条件合并。
// 参数说明：
// - ctx：远端完成请求的期限。
// - plan：已校验完整范围并冻结写入的会话。
// - uploadID：原会话的 S3 uploadId。
// - tags：按原物理顺序保存的 S3 分片回执。
// 返回：远端 ETag 和版本标识供读回复验，无法确认时保持未知。
func (s *S3MultipartSessions) sendMultipartComplete(ctx context.Context, plan S3MultipartPlan, uploadID string, tags []string) (string, string, error) {
	parts := make([]s3types.CompletedPart, len(tags))
	for index, tag := range tags {
		if !validS3ETag(tag) {
			return "", "", ErrS3MultipartUnknown
		}
		part := plan.spec.Parts[index]
		parts[index] = s3types.CompletedPart{
			PartNumber:     aws.Int32(int32(index + 1)),
			ETag:           aws.String(tag),
			ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(part.SHA256[:])),
		}
	}

	// S3 根据原对象缺席条件原子发布，避免覆盖其它对象。回包未知时先保留原事实做读回查证。
	result, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:        aws.String(s.options.Bucket),
		Key:           aws.String(plan.object.String()),
		UploadId:      aws.String(uploadID),
		IfNoneMatch:   aws.String("*"),
		ChecksumType:  s3types.ChecksumTypeComposite,
		MpuObjectSize: aws.Int64(plan.bytes),
		MultipartUpload: &s3types.CompletedMultipartUpload{
			Parts: parts,
		},
	}, func(options *s3.Options) {
		options.Retryer = aws.NopRetryer{}
	})
	if err != nil {
		return "", "", fmt.Errorf("%w: S3 完成回执: %w", ErrS3MultipartUnknown, err)
	}
	tag, version := aws.ToString(result.ETag), aws.ToString(result.VersionId)
	if aws.ToString(result.Key) != plan.object.String() || aws.ToString(result.Bucket) != s.options.Bucket ||
		!validS3ETag(tag) || !validS3VersionID(version) {
		return "", "", ErrS3MultipartUnknown
	}
	return tag, version, nil
}

// verifyMultipartObject 业务作用：证明实际 S3 对象属于原计划，并核对正文长度和 SHA-256。
// 参数说明：
// - ctx：读取完整 S3 对象证据的期限。
// - plan：固定远端目标及业务封印。
// - tag：已知完成响应的 ETag，可为空。
// - version：已知完成响应的对象版本，可为空。
// 返回：来自同一实际对象的持久回执。其它对象、缺失对象或内容不一致时保留未知。
func (s *S3MultipartSessions) verifyMultipartObject(ctx context.Context, plan S3MultipartPlan, tag, version string) (S3MultipartReceipt, error) {
	return s.readVerifiedMultipartObject(ctx, plan, tag, version, nil)
}

// readVerifiedMultipartObject 业务作用：从原物理 S3 对象读取并复验完整正文，可同时写入私有派生材料。
// 参数说明：
// - ctx：实际读回与完整性查证的共同期限。
// - plan：原对象位置和固定完整摘要。
// - tag：已知时限制到原对象 ETag。
// - version：已知时限制到原可用对象版本。
// - destination：可选的私有暂存，只在完整复验成功后才可采用其内容。
// 返回：匹配原对象的完整回执；正文不符或写入失败时不能使用暂存结果。
func (s *S3MultipartSessions) readVerifiedMultipartObject(ctx context.Context, plan S3MultipartPlan, tag, version string, destination io.Writer) (S3MultipartReceipt, error) {
	request := &s3.GetObjectInput{
		Bucket: aws.String(s.options.Bucket),
		Key:    aws.String(plan.object.String()),
	}
	if tag != "" {
		request.IfMatch = aws.String(tag)
	}
	if version != "" {
		request.VersionId = aws.String(version)
	}
	result, err := s.client.GetObject(ctx, request)
	if err != nil {
		return S3MultipartReceipt{}, fmt.Errorf("%w: S3 原对象读回: %w", ErrS3MultipartUnknown, err)
	}
	if result.Body == nil {
		return S3MultipartReceipt{}, ErrS3MultipartUnknown
	}
	defer result.Body.Close()
	actualTag, actualVersion := aws.ToString(result.ETag), aws.ToString(result.VersionId)
	if !validS3ETag(actualTag) || !validS3VersionID(actualVersion) || (tag != "" && actualTag != tag) ||
		(version != "" && actualVersion != version) || aws.ToInt64(result.ContentLength) != plan.bytes ||
		result.Metadata[s3MultipartSealMetadata] != plan.seal ||
		result.Metadata[s3MultipartSHA256Metadata] != hex.EncodeToString(plan.spec.TotalSHA256[:]) {
		return S3MultipartReceipt{}, ErrS3MultipartUnknown
	}
	actual := sha256.New()
	var writer io.Writer = actual
	if destination != nil {
		writer = io.MultiWriter(actual, destination)
	}
	n, err := io.Copy(writer, io.LimitReader(result.Body, plan.bytes))
	if err != nil {
		return S3MultipartReceipt{}, fmt.Errorf("%w: 读取 S3 对象内容: %w", ErrS3MultipartUnknown, err)
	}
	var trailing [1]byte
	if _, err := io.ReadFull(result.Body, trailing[:]); err != io.EOF ||
		n != plan.bytes || [32]byte(actual.Sum(nil)) != plan.spec.TotalSHA256 {
		return S3MultipartReceipt{}, ErrS3MultipartUnknown
	}
	return S3MultipartReceipt{
		Key:       plan.object,
		Bytes:     plan.bytes,
		SHA256:    plan.spec.TotalSHA256,
		ETag:      actualTag,
		VersionID: actualVersion,
	}, nil
}

// validS3VersionID 业务作用：保证回执中的可选远端版本可以原样用于后续查证。
// 参数说明：
// - value：远端返回的对象版本，空表示后端未提供版本。
// 返回：内容有界且符合稳定回执要求时为真。
func validS3VersionID(value string) bool {
	return len(value) <= 1024 && !strings.ContainsAny(value, "\x00\r\n")
}
