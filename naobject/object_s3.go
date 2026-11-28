package naobject

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/smithy-go/encoding/httpbinding"
	"nasa/nabase/httpclient"
)

const (
	objectChecksumHeader = "X-Amz-Meta-Sha256"
	objectContentHash    = "X-Amz-Content-Sha256"
	emptyS3Hash          = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

type s3ObjectRequest struct {
	method      string
	key         ObjectKey
	body        []byte
	contentType string
	createOnly  bool
	bucketOnly  bool
}

// Put 业务作用：验证有界原正文，用同一摘要签署并写入对象完整性证据。
// 参数说明：
// - ctx：原上传完成及关闭预算。
// - input：原对象身份、内容与覆盖约束，完成前不得并发修改数据。
// 返回：已收到成功状态及合规元数据时交付。条件创建冲突、超限或未知状态均失败。
func (s *S3ObjectStore) Put(ctx context.Context, input PutObject) (ObjectMetadata, error) {
	return runS3Object(s, ctx, objectPut, func(result ObjectMetadata) uint64 {
		return result.Size
	}, func(call context.Context, state *s3ObjectState) (ObjectMetadata, error) {
		if len(input.Body) > state.maxBytes {
			return ObjectMetadata{}, ObjectSizeError{
				Actual: uint64(len(input.Body)),
				Max:    state.maxBytes,
			}
		}
		if input.Mode != Overwrite && input.Mode != CreateOnly || len(input.ContentType) > 255 ||
			!utf8.ValidString(input.ContentType) || strings.ContainsFunc(input.ContentType, unicode.IsControl) {
			return ObjectMetadata{}, ErrObjectConfig
		}
		return readS3Response(call, state, s3ObjectRequest{
			method:      http.MethodPut,
			key:         input.Key,
			body:        input.Body,
			contentType: input.ContentType,
			createOnly:  input.Mode == CreateOnly,
		}, func(response *http.Response, digest string) (ObjectMetadata, error) {
			if response.StatusCode == http.StatusPreconditionFailed {
				return ObjectMetadata{}, ErrObjectAlreadyExists
			}
			if !objectStatusOK(response.StatusCode) {
				return ObjectMetadata{}, ObjectStatusError{StatusCode: response.StatusCode}
			}
			value, err := objectMetadata(input.Key, response.Header, uint64(len(input.Body)))
			if err == nil {
				value.SHA256 = &digest
			}
			return value, err
		})
	})
}

// Get 业务作用：在声明长度与实际读取两层容量内收取对象，按要求核对完整 SHA-256。
// 参数说明：
// - ctx：完整下载、校验及响应释放的原预算。
// - key：已经验证的原对象身份。
// 返回：完整且符合校验要求的对象与元数据。远端不存在、损坏、超限或读取失败时不交付部分正文。
func (s *S3ObjectStore) Get(ctx context.Context, key ObjectKey) (GetObject, error) {
	return runS3Object(s, ctx, objectGet, func(result GetObject) uint64 {
		return uint64(len(result.Body))
	}, func(call context.Context, state *s3ObjectState) (GetObject, error) {
		return readS3Response(call, state, s3ObjectRequest{
			method: http.MethodGet,
			key:    key,
		}, func(response *http.Response, _ string) (GetObject, error) {
			return state.readObject(key, response)
		})
	})
}

// Head 业务作用：向当前目标查询对象大小和受限元数据，无需下载正文。
// 参数说明：
// - ctx：该查询原预算。
// - key：确切对象身份。
// 返回：远端存在且元数据完整时返回；摘要可缺省，本操作不核对正文与摘要。
func (s *S3ObjectStore) Head(ctx context.Context, key ObjectKey) (ObjectMetadata, error) {
	return runS3Object(s, ctx, objectHead, nil, func(call context.Context, state *s3ObjectState) (ObjectMetadata, error) {
		return readS3Response(call, state, s3ObjectRequest{
			method: http.MethodHead,
			key:    key,
		}, func(response *http.Response, _ string) (ObjectMetadata, error) {
			if err := objectReadStatus(response.StatusCode); err != nil {
				return ObjectMetadata{}, err
			}
			size, err := strconv.ParseUint(response.Header.Get("Content-Length"), 10, 64)
			if err != nil {
				return ObjectMetadata{}, ErrObjectResponse
			}
			if size > uint64(state.maxBytes) {
				return ObjectMetadata{}, ObjectSizeError{
					Actual: size,
					Max:    state.maxBytes,
				}
			}
			return objectMetadata(key, response.Header, size)
		})
	})
}

// Delete 业务作用：删去原确定对象，远端确认不存在也作为幂等完成。
// 参数说明：
// - ctx：原删除操作的预算。
// - key：已经校验的对象身份。
// 返回：远端返回成功或 404 时成功，其它状态与传输异常保持原分类。
func (s *S3ObjectStore) Delete(ctx context.Context, key ObjectKey) error {
	_, err := runS3Object(s, ctx, objectDelete, nil, func(call context.Context, state *s3ObjectState) (struct{}, error) {
		return readS3Response(call, state, s3ObjectRequest{
			method: http.MethodDelete,
			key:    key,
		}, func(response *http.Response, _ string) (struct{}, error) {
			if !objectStatusOK(response.StatusCode) && response.StatusCode != http.StatusNotFound {
				return struct{}{}, ObjectStatusError{StatusCode: response.StatusCode}
			}
			return struct{}{}, nil
		})
	})
	return err
}

// HealthCheck 业务作用：以原实际凭据验证配置 bucket 的可访问性。
// 参数说明：
// - ctx：原就绪检查期限。
// 返回：远端 HEAD bucket 确认成功时为 nil。权限、网络或目标不存在保留拒绝。
func (s *S3ObjectStore) HealthCheck(ctx context.Context) error {
	_, err := runS3Object(s, ctx, objectBucketProbe, nil, func(call context.Context, state *s3ObjectState) (struct{}, error) {
		return readS3Response(call, state, s3ObjectRequest{
			method:     http.MethodHead,
			bucketOnly: true,
		}, func(response *http.Response, _ string) (struct{}, error) {
			if !objectStatusOK(response.StatusCode) {
				return struct{}{}, ObjectStatusError{StatusCode: response.StatusCode}
			}
			return struct{}{}, nil
		})
	})
	return err
}

// readS3Response 业务作用：执行单次签名传输，保留响应及其真实关闭期间的原资源责任。
// 参数说明：
// - ctx：签名、传输与响应处理共同期限。
// - state：仍由当前调用借用的固定签名和目的状态。
// - input：原方法与对象输入。
// - consume：对原响应执行有界业务判定。
// 返回：实际响应处理且关闭成功才交付数据，失败时外部写入仍可能发生。
func readS3Response[T any](ctx context.Context, state *s3ObjectState, input s3ObjectRequest,
	consume func(*http.Response, string) (T, error)) (value T, err error) {
	request, digest, err := state.signedRequest(ctx, input)
	if err != nil {
		return value, err
	}
	response, err := state.pool.RoundTrip(request)
	if err != nil {
		return value, objectTransportError{cause: err}
	}
	defer func() {
		if closeErr := response.Body.Close(); closeErr != nil && err == nil {
			var zero T
			value, err = zero, objectTransportError{cause: closeErr}
		}
	}()
	return consume(response, digest)
}

// signedRequest 业务作用：以唯一原 bucket 路径和同一次完整摘要签署 S3 请求。
// 参数说明：
// - ctx：原对象调用预算。
// - input：当前确切方法、对象路径、正文及条件创建。
// 返回：尚未发出的签名请求与正文摘要，非法目标、超时或签名失败不传输。
func (s *s3ObjectState) signedRequest(ctx context.Context, input s3ObjectRequest) (*http.Request, string, error) {
	target := s.endpoint
	if !input.bucketOnly {
		if input.key.value == "" {
			return nil, "", ErrObjectKey
		}
		target.RawPath += "/" + httpbinding.EscapePath(input.key.value, false)
		target.Path, _ = url.PathUnescape(target.RawPath)
	}
	var body io.Reader
	digest := emptyS3Hash
	if input.method == http.MethodPut {
		hash := sha256.Sum256(input.body)
		digest = hex.EncodeToString(hash[:])
		body = bytes.NewReader(input.body)
	}
	request, err := http.NewRequestWithContext(ctx, input.method, target.String(), body)
	if err != nil {
		return nil, "", ErrObjectConfig
	}
	request.GetBody = nil
	request.Header.Set("User-Agent", httpclient.DefaultUserAgent)
	request.Header.Set(objectContentHash, digest)
	if input.method == http.MethodPut {
		request.Header.Set(objectChecksumHeader, digest)
	}
	if input.contentType != "" {
		request.Header.Set("Content-Type", input.contentType)
	}
	if input.createOnly {
		// 把不存在条件交给存储端原子裁决，避免先查询再写入产生覆盖竞争。
		request.Header.Set("If-None-Match", "*")
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if err := s.signer.SignHTTP(ctx, aws.Credentials{
		AccessKeyID:     string(s.material.access),
		SecretAccessKey: string(s.material.key),
		SessionToken:    string(s.material.token),
	}, request, digest, "s3", s.region, time.Now()); err != nil {
		return nil, "", ErrObjectConfig
	}
	return request, digest, nil
}

// readObject 业务作用：在读取 S3 正文时复核真实字节约束，再验证持久摘要。
// 参数说明：
// - key：本次请求的确切对象身份。
// - response：实际远端返回的状态、元数据和正文。
// 返回：完整对象或独立失败，过量、未知、损坏均不会产生可用前缀。
func (s *s3ObjectState) readObject(key ObjectKey, response *http.Response) (GetObject, error) {
	if err := objectReadStatus(response.StatusCode); err != nil {
		return GetObject{}, err
	}
	if response.ContentLength > int64(s.maxBytes) {
		return GetObject{}, ObjectSizeError{
			Actual: uint64(response.ContentLength),
			Max:    s.maxBytes,
		}
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, int64(s.maxBytes)+1))
	if len(body) > s.maxBytes {
		return GetObject{}, ObjectSizeError{
			Actual: uint64(len(body)),
			Max:    s.maxBytes,
		}
	}
	if err != nil {
		return GetObject{}, objectTransportError{cause: err}
	}
	meta, err := objectMetadata(key, response.Header, uint64(len(body)))
	if err != nil {
		return GetObject{}, err
	}
	if meta.SHA256 == nil {
		if s.checksum {
			return GetObject{}, ErrObjectNoChecksum
		}
	} else {
		digest := sha256.Sum256(body)
		if *meta.SHA256 != hex.EncodeToString(digest[:]) {
			return GetObject{}, ErrObjectChecksum
		}
	}
	return GetObject{
		Metadata: meta,
		Body:     body,
	}, nil
}
