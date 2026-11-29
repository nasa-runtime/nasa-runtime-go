package naobject

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const s3VideoSealMetadata = "nasa-video-plan"
const s3VideoSHAMetadata = "nasa-video-sha256"

// S3VideoDerivationOptions 指定同一已完成主对象的一组帧及宿主受控的本地暂存根。
type S3VideoDerivationOptions struct {
	ScratchPath string
	Frames      []VideoFrame
}

// S3VideoFrameReceipt 保存单帧的固定目标和目前可证明的发布事实。
type S3VideoFrameReceipt struct {
	Key       ObjectKey
	State     VideoObjectState
	Bytes     int64
	SHA256    [32]byte
	ETag      string
	VersionID string
}

// S3VideoDerivationReceipt 记录所属的已确认主对象及按声明顺序排列的各帧。
type S3VideoDerivationReceipt struct {
	Source S3MultipartReceipt
	Frames []S3VideoFrameReceipt
}

// DeriveVideo 业务作用：使用已确认的原 multipart 对象按固定声明发布各帧并持久确认原版本。
// 参数说明：
// - ctx：原对象读取、帧处理、远端发布和确认的共同期限。
// - source：已完成或可查回真实原对象的应用上传计划。
// - options：首次固定的帧组与宿主允许写入的暂存根。
// 返回：已确认主对象和逐帧结果；失败后用同一声明从持久记录查回原帧，保留未知责任。
func (s *S3MultipartSessions) DeriveVideo(ctx context.Context, source S3MultipartPlan, options S3VideoDerivationOptions) (S3VideoDerivationReceipt, error) {
	if !s.acceptsMultipartPlan(source) || videoInputDemuxer(nfsExt(source.spec.Filename)) == "" {
		return S3VideoDerivationReceipt{}, ErrS3MultipartPlan
	}
	if err := validateVideoInputSize(source.bytes); err != nil {
		return S3VideoDerivationReceipt{}, err
	}
	frames, err := planVideoFrames(options.Frames)
	if err != nil {
		return S3VideoDerivationReceipt{}, err
	}
	if len(frames) == 0 {
		return S3VideoDerivationReceipt{}, ErrS3MultipartPlan
	}
	result := S3VideoDerivationReceipt{Frames: make([]S3VideoFrameReceipt, len(frames))}
	for index, frame := range frames {
		key, err := NewObjectKey(path.Dir(source.object.String()) + "/.frames/" + strconv.Itoa(index+1) + frame.Extension + "." + frame.Format)
		if err != nil {
			return S3VideoDerivationReceipt{}, ErrS3MultipartPlan
		}
		result.Frames[index] = S3VideoFrameReceipt{
			Key:   key,
			State: VideoObjectPending,
		}
	}
	// 先读取已确认的原版本，无原始文件流的调用不能发出新的 multipart 合并。
	result.Source, err = s.Complete(ctx, source, nil)
	if err != nil {
		return result, err
	}
	material, err := json.Marshal(frames)
	if err != nil {
		return result, ErrS3MultipartPlan
	}
	digest := sha256.Sum256([]byte(source.seal + "\x00" + result.Source.ETag + "\x00" + result.Source.VersionID + "\x00" + string(material)))
	plan := s3VideoPlan{
		key:   source.key + ":video",
		seal:  hex.EncodeToString(digest[:]),
		count: len(frames),
	}
	var file *os.File
	for index := range frames {
		ordinal := index + 1
		receipt := &result.Frames[index]
		claim, err := s.frameClaim(ctx, plan, ordinal, "", nil)
		if err != nil {
			return result, err
		}
		var body []byte
		if claim.action == "PREPARE" {
			if file == nil {
				staged, release, err := openVideoScratch(options.ScratchPath)
				if err != nil {
					return result, err
				}
				defer release()
				// 只从与主回执完全匹配的物理对象生成新帧，已确认或未知帧不重新生成。
				if _, err := s.readVerifiedMultipartObject(ctx, source, result.Source.ETag, result.Source.VersionID, staged); err != nil {
					return result, err
				}
				file = staged
			}
			body, err = decodeVideoFrameFromStart(ctx, file, source.spec.Filename, &frames[index])
			if err != nil {
				return result, err
			}
			var owner [16]byte
			if _, err := rand.Read(owner[:]); err != nil {
				return result, err
			}
			claim, err = s.frameClaim(ctx, plan, ordinal, hex.EncodeToString(owner[:]), body)
			if err != nil {
				receipt.State = VideoObjectUnknown
				return result, err
			}
		}
		receipt.Bytes, receipt.SHA256 = claim.bytes, claim.sha
		if claim.action == "COMPLETE" {
			receipt.ETag, receipt.VersionID = claim.tag, claim.version
			receipt.State = VideoObjectConfirmed
			continue
		}
		receipt.State = VideoObjectUnknown
		if claim.action == "SEND" {
			claim.tag, claim.version, err = s.sendS3VideoFrame(ctx, plan, *receipt, body)
			if err != nil {
				return result, err
			}
		}
		verified, err := s.verifyS3VideoFrame(ctx, plan, *receipt, claim.tag, claim.version)
		if err != nil {
			return result, err
		}
		if err := s.saveVideoFrame(ctx, plan, ordinal, verified); err != nil {
			return result, err
		}
		*receipt = verified
	}
	return result, nil
}

// sendS3VideoFrame 业务作用：按已持久授权的精确对象名条件发布该帧。
// 参数说明：
// - ctx：该次 S3 请求的期限。
// - plan：原主对象和帧声明的持久封印。
// - frame：固定目标和在 Redis 确认的原内容。
// - body：此次已授权发送的实际编码帧。
// 返回：可供读回的 ETag 和版本；结果不明时后续调用查证原对象。
func (s *S3MultipartSessions) sendS3VideoFrame(ctx context.Context, plan s3VideoPlan, frame S3VideoFrameReceipt, body []byte) (string, string, error) {
	// 只有原键缺席时才允许写入，回包未知保留原写入阶段用于独立查证。
	output, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:         aws.String(s.options.Bucket),
		Key:            aws.String(frame.Key.String()),
		Body:           bytes.NewReader(body),
		IfNoneMatch:    aws.String("*"),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(frame.SHA256[:])),
		Metadata: map[string]string{
			s3VideoSealMetadata: plan.seal,
			s3VideoSHAMetadata:  hex.EncodeToString(frame.SHA256[:]),
		},
	}, func(options *s3.Options) {
		options.Retryer = aws.NopRetryer{}
	})
	if err != nil {
		return "", "", fmt.Errorf("%w: 派生帧条件发布: %w", ErrS3MultipartUnknown, err)
	}
	tag, version := aws.ToString(output.ETag), aws.ToString(output.VersionId)
	if !validS3ETag(tag) || !validS3VersionID(version) {
		return "", "", ErrS3MultipartUnknown
	}
	return tag, version, nil
}

// verifyS3VideoFrame 业务作用：从原帧的真实响应复验身份、正文和远端版本。
// 参数说明：
// - ctx：读取对象证据的期限。
// - plan：原帧所绑定主对象及声明的封印。
// - frame：持久保存的原帧目标和实际正文承诺。
// - tag：出站收据可用时限定到该 ETag。
// - version：出站收据可用时限定到该对象版本。
// 返回：完整正文与持久承诺相符后的真实帧收据；外来对象、缺席或响应差异继续保持未知。
func (s *S3MultipartSessions) verifyS3VideoFrame(ctx context.Context, plan s3VideoPlan, frame S3VideoFrameReceipt, tag, version string) (S3VideoFrameReceipt, error) {
	request := &s3.GetObjectInput{
		Bucket: aws.String(s.options.Bucket),
		Key:    aws.String(frame.Key.String()),
	}
	if tag != "" {
		request.IfMatch = aws.String(tag)
	}
	if version != "" {
		request.VersionId = aws.String(version)
	}
	result, err := s.client.GetObject(ctx, request)
	if err != nil {
		return frame, fmt.Errorf("%w: 派生帧读回: %w", ErrS3MultipartUnknown, err)
	}
	if result.Body == nil {
		return frame, ErrS3MultipartUnknown
	}
	defer result.Body.Close()
	actualTag, actualVersion := aws.ToString(result.ETag), aws.ToString(result.VersionId)
	if !validS3ETag(actualTag) || !validS3VersionID(actualVersion) || (tag != "" && actualTag != tag) ||
		(version != "" && actualVersion != version) || aws.ToInt64(result.ContentLength) != frame.Bytes ||
		result.Metadata[s3VideoSealMetadata] != plan.seal ||
		result.Metadata[s3VideoSHAMetadata] != hex.EncodeToString(frame.SHA256[:]) {
		return frame, ErrS3MultipartUnknown
	}
	hash := sha256.New()
	count, err := io.Copy(hash, io.LimitReader(result.Body, frame.Bytes+1))
	if err != nil || count != frame.Bytes || [32]byte(hash.Sum(nil)) != frame.SHA256 {
		return frame, ErrS3MultipartUnknown
	}
	frame.ETag, frame.VersionID = actualTag, actualVersion
	frame.State = VideoObjectConfirmed
	return frame, nil
}
