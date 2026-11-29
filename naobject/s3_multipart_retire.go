package naobject

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/redis/go-redis/v9"
)

// S3MultipartRetirement 标识已核对物理缺席且永久退役的原计划。
// UploadID 为空表示原预约未取得任何远端创建权。
type S3MultipartRetirement struct {
	Key      ObjectKey
	UploadID string
}

// 只有未取得发布权且所有分片尝试均已退出的活跃会话能关闭为退役状态。
var reserveS3MultipartRetirement = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return {"CONFLICT"}
end
local state = redis.call("HGET", KEYS[1], "state")
local upload = redis.call("HGET", KEYS[1], "upload")
if not upload then
    if redis.call("HLEN", KEYS[1]) == 3 then
        if state == "RETIRED" then
            return {"RETIRED_UNSTARTED"}
        end
        if state == "RESERVED" then
            redis.call("HSET", KEYS[1], "state", "RETIRING_UNSTARTED")
            return {"VERIFY_UNSTARTED"}
        end
        if state == "RETIRING_UNSTARTED" then
            return {"VERIFY_UNSTARTED"}
        end
    end
    return {"CONFLICT"}
end
if state == "RETIRED" then
    return {"RETIRED", upload}
end
local retirer = redis.call("HGET", KEYS[1], "retirer")
if state == "RETIRING" then
    if not retirer or string.len(retirer) ~= 32 then
        return {"CONFLICT"}
    end
    if retirer == ARGV[4] then
        return {"ABORT", upload}
    end
    return {"CHECK", upload}
end
if state ~= "ACTIVE" or redis.call("HLEN", KEYS[1]) > tonumber(ARGV[3]) + 4 then
    return {"CONFLICT"}
end
for _, field in ipairs(redis.call("HKEYS", KEYS[1])) do
    if field ~= "seal" and field ~= "object" and field ~= "state" and field ~= "upload" then
        if string.sub(field, 1, 5) ~= "part:" then
            return {"CONFLICT"}
        end
        local ordinal = string.sub(field, 6)
        local number = tonumber(ordinal)
        if not number or number < 1 or number > tonumber(ARGV[3]) or tostring(math.floor(number)) ~= ordinal then
            return {"CONFLICT"}
        end
    end
end
redis.call("HSET", KEYS[1], "state", "RETIRING", "retirer", ARGV[4])
return {"ABORT", upload}
`)

// 保留身份与已退役事实，确认后才能释放原分片记录。
var confirmS3MultipartRetirement = redis.NewScript(`
if redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] or
    redis.call("HGET", KEYS[1], "upload") ~= ARGV[3] then
    return 0
end
local state = redis.call("HGET", KEYS[1], "state")
if state == "RETIRED" then
    return 1
end
local retirer = redis.call("HGET", KEYS[1], "retirer")
if state ~= "RETIRING" or not retirer or string.len(retirer) ~= 32 then
    return 0
end
redis.call("HSET", KEYS[1], "state", "RETIRED")
redis.call("HDEL", KEYS[1], "retirer")
for i = 1, tonumber(ARGV[4]) do
    redis.call("HDEL", KEYS[1], "part:" .. i)
end
return 1
`)

// 无远端创建权的预约先封闭之后才接受缺席证据，保留原计划作为稳定的退役回执。
var confirmS3MultipartUnstarted = redis.NewScript(`
if redis.call("HLEN", KEYS[1]) ~= 3 or
    redis.call("HGET", KEYS[1], "seal") ~= ARGV[1] or redis.call("HGET", KEYS[1], "object") ~= ARGV[2] then
    return 0
end
local state = redis.call("HGET", KEYS[1], "state")
if state == "RETIRED" then
    return 1
end
if state ~= "RETIRING_UNSTARTED" then
    return 0
end
redis.call("HSET", KEYS[1], "state", "RETIRED")
return 1
`)

// Retire 业务作用：停止接收新片，按原 uploadId 中止可退役会话并持久确认远端缺席。
// 参数说明：
// - ctx：状态冻结、中止与远端复验的共同期限。
// - plan：持有原计划的业务方指定的上传。
// 返回：远端上传和对象均缺席时交付持久回执。未许可创建的预约可直接查证，已取得未知创建权时保持原责任。
func (s *S3MultipartSessions) Retire(ctx context.Context, plan S3MultipartPlan) (S3MultipartRetirement, error) {
	if !s.acceptsMultipartPlan(plan) {
		return S3MultipartRetirement{}, ErrS3MultipartPlan
	}
	var retirer [16]byte
	if _, err := rand.Read(retirer[:]); err != nil {
		return S3MultipartRetirement{}, fmt.Errorf("%w: 退役权随机源: %w", ErrS3MultipartUnknown, err)
	}
	object := plan.object.String()
	count := len(plan.spec.Parts)

	// 在远端动作前关闭新片和发布权，已发出而未确认的分片仍由原请求持有。
	reply, err := reserveS3MultipartRetirement.Run(ctx, s.store.client, []string{plan.key},
		plan.seal, object, count, hex.EncodeToString(retirer[:])).StringSlice()
	if err != nil {
		return S3MultipartRetirement{}, fmt.Errorf("%w: 确认退役权: %w", ErrS3MultipartUnknown, err)
	}
	if len(reply) == 1 {
		switch reply[0] {
		case "RETIRED_UNSTARTED":
			return S3MultipartRetirement{Key: plan.object}, nil
		case "VERIFY_UNSTARTED":
			return s.confirmUnstartedRetirement(ctx, plan)
		case "CONFLICT":
			return S3MultipartRetirement{}, ErrS3MultipartConflict
		}
	}
	if len(reply) != 2 || !validS3MultipartUploadID(reply[1]) {
		return S3MultipartRetirement{}, ErrS3MultipartUnknown
	}
	receipt := S3MultipartRetirement{
		Key:      plan.object,
		UploadID: reply[1],
	}
	switch reply[0] {
	case "RETIRED":
		return receipt, nil
	case "ABORT":
		// 原目标已有对象时保留待查事实，只有实际缺席才发送原远端中止。
		if err := s.requireMultipartObjectAbsent(ctx, object); err != nil {
			return S3MultipartRetirement{}, err
		}
		_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
			Bucket:   aws.String(s.options.Bucket),
			Key:      aws.String(object),
			UploadId: aws.String(receipt.UploadID),
		}, func(options *s3.Options) {
			options.Retryer = aws.NopRetryer{}
		})
		if err != nil && s3MultipartErrorCode(err) != "NoSuchUpload" {
			return S3MultipartRetirement{}, fmt.Errorf("%w: S3 中止回执: %w", ErrS3MultipartUnknown, err)
		}
	case "CHECK":
		// 后续副本只读查证原上传结局。
	default:
		return S3MultipartRetirement{}, ErrS3MultipartUnknown
	}

	// 同时核对远端会话与对象缺席，避免将已完成会话误报为中止。
	_, err = s.client.ListParts(ctx, &s3.ListPartsInput{
		Bucket:   aws.String(s.options.Bucket),
		Key:      aws.String(object),
		UploadId: aws.String(receipt.UploadID),
		MaxParts: aws.Int32(1),
	})
	if err == nil || s3MultipartErrorCode(err) != "NoSuchUpload" {
		return S3MultipartRetirement{}, fmt.Errorf("%w: 原上传缺席尚未确认", ErrS3MultipartUnknown)
	}
	if err := s.requireMultipartObjectAbsent(ctx, object); err != nil {
		return S3MultipartRetirement{}, err
	}

	// 同次保存稳定退役事实并退掉原片证据，时钟及后续重试不重新授予该上传身份。
	saved, err := confirmS3MultipartRetirement.Run(ctx, s.store.client, []string{plan.key},
		plan.seal, object, receipt.UploadID, count).Int()
	if err != nil {
		return S3MultipartRetirement{}, fmt.Errorf("%w: 保存退役回执: %w", ErrS3MultipartUnknown, err)
	}
	if saved != 1 {
		return S3MultipartRetirement{}, ErrS3MultipartConflict
	}
	return receipt, nil
}

// confirmUnstartedRetirement 业务作用：在原预约停止发放创建权后，永久确认该目标没有远端责任。
// 参数说明：
// - ctx：远端缺席查证和持久确认的共同期限。
// - plan：已封闭但未取得创建权的原计划。
// 返回：没有任何相同远端会话和对象时保存退役结果，查询冲突时保留原封闭责任。
func (s *S3MultipartSessions) confirmUnstartedRetirement(ctx context.Context, plan S3MultipartPlan) (S3MultipartRetirement, error) {
	object := plan.object.String()
	candidates, truncated, err := s.listMultipartCandidates(ctx, object)
	if err != nil {
		return S3MultipartRetirement{}, err
	}
	if truncated {
		return S3MultipartRetirement{}, ErrS3MultipartUnknown
	}
	for _, item := range candidates {
		if aws.ToString(item.Key) == object {
			// 原预约从未拥有 uploadId，任何同名候选都没有本代中止或认领授权。
			return S3MultipartRetirement{}, ErrS3MultipartUnknown
		}
	}
	if err := s.requireMultipartObjectAbsent(ctx, object); err != nil {
		return S3MultipartRetirement{}, err
	}
	saved, err := confirmS3MultipartUnstarted.Run(ctx, s.store.client, []string{plan.key}, plan.seal, object).Int()
	if err != nil {
		return S3MultipartRetirement{}, fmt.Errorf("%w: 保存未创建会话的退役回执: %w", ErrS3MultipartUnknown, err)
	}
	if saved != 1 {
		return S3MultipartRetirement{}, ErrS3MultipartConflict
	}
	return S3MultipartRetirement{Key: plan.object}, nil
}

// requireMultipartObjectAbsent 业务作用：确认原目标无对象，避免将发布或碰撞解释为清理成功。
// 参数说明：
// - ctx：本次远端只读复验的期限。
// - object：会话持有的固定对象 key。
// 返回：S3 确认对象缺席时成功；目标存在、权限不足或传输失败时保持未知。
func (s *S3MultipartSessions) requireMultipartObjectAbsent(ctx context.Context, object string) error {
	_, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.options.Bucket),
		Key:    aws.String(object),
	})
	switch s3MultipartErrorCode(err) {
	case "NotFound", "NoSuchKey":
		return nil
	default:
		if err != nil {
			return fmt.Errorf("%w: S3 对象缺席查证: %w", ErrS3MultipartUnknown, err)
		}
		return fmt.Errorf("%w: 原 S3 目标已有对象", ErrS3MultipartUnknown)
	}
}

// s3MultipartErrorCode 业务作用：仅以远端协议错误码识别物理缺席的响应。
// 参数说明：
// - err：该次 S3 请求返回的错误。
// 返回：远端确切错误码，只有本地错误或成功时为空。
func s3MultipartErrorCode(err error) string {
	var result interface {
		ErrorCode() string
	}
	if errors.As(err, &result) {
		return result.ErrorCode()
	}
	return ""
}
