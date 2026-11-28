package naobject

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"nasa/nasecret"
)

// MaxObjectRequestTimeout 是一个独立对象调用可显式使用的最大期限。
const MaxObjectRequestTimeout = 365 * 24 * time.Hour

// S3Credentials 是访问 ID、签名密钥和可选会话令牌的原材料容器。
type S3Credentials struct {
	AccessKeyID     *nasecret.SecretBytes
	SecretAccessKey *nasecret.SecretBytes
	SessionToken    *nasecret.SecretBytes
}

// S3ObjectOptions 固定 path-style 目的、SigV4 区域、原材料及调用额度。
type S3ObjectOptions struct {
	Endpoint        string
	Bucket          string
	Region          string
	Credentials     S3Credentials
	RequestTimeout  time.Duration
	MaxObjectBytes  int
	RequireChecksum bool
}

type s3ObjectMaterials struct {
	access []byte
	key    []byte
	token  []byte
}

// S3ObjectStore 拥有原固定 S3 连接池，并在实际调用结束后归还材料。
type S3ObjectStore struct {
	state *s3ObjectState
}

type s3ObjectState struct {
	measurements objectMeasurements
	endpoint     url.URL
	region       string
	material     s3ObjectMaterials
	timeout      time.Duration
	maxBytes     int
	checksum     bool
	signer       *v4.Signer
	pool         *http.Transport
	mu           sync.Mutex
	stopped      bool
	active       int
	done         chan struct{}
}

// DefaultS3ObjectOptions 业务作用：用显式目的和原凭据建立有界对象存储初值。
// 参数说明：
// - endpoint：可能携带部署路径前缀的 S3 根 URL。
// - bucket：原 path-style bucket 名称。
// - region：签名使用的确切区域。
// - credentials：调用方持有的材料容器。
// 返回：10 秒单次期限、16 MiB 对象容量及必需 GET 摘要；未校验或发起连接。
func DefaultS3ObjectOptions(endpoint, bucket, region string, credentials S3Credentials) S3ObjectOptions {
	return S3ObjectOptions{
		Endpoint:        endpoint,
		Bucket:          bucket,
		Region:          region,
		Credentials:     credentials,
		RequestTimeout:  10 * time.Second,
		MaxObjectBytes:  16 << 20,
		RequireChecksum: true,
	}
}

// NewS3ObjectStore 业务作用：验证原目标和材料，建立私有连接池及后端签名所需的独立材料。
// 参数说明：
// - ctx：配置验证与原材料复制的共同期限。
// - options：原端点、签名区域、凭据及有限请求条件。
// 返回：尚未拨号的完整 store。非法配置或材料拒绝，原容器仍由调用者负责。
func NewS3ObjectStore(ctx context.Context, options S3ObjectOptions) (*S3ObjectStore, error) {
	if ctx == nil || !validObjectBucket(options.Bucket) || !validObjectRegion(options.Region) ||
		options.MaxObjectBytes < 1 || options.MaxObjectBytes > MaxObjectBytes ||
		options.RequestTimeout <= 0 || options.RequestTimeout > MaxObjectRequestTimeout {
		return nil, ErrObjectConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	endpoint, err := objectBucketEndpoint(options.Endpoint, options.Bucket)
	if err != nil {
		return nil, err
	}
	material, err := ownS3Materials(ctx, options.Credentials)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		material.erase()
		return nil, err
	}
	dialer := &net.Dialer{
		Timeout:   min(10*time.Second, options.RequestTimeout),
		KeepAlive: 30 * time.Second,
	}
	return &S3ObjectStore{state: &s3ObjectState{
		endpoint: endpoint,
		region:   strings.Clone(options.Region),
		material: material,
		timeout:  options.RequestTimeout,
		maxBytes: options.MaxObjectBytes,
		checksum: options.RequireChecksum,
		signer: v4.NewSigner(func(options *v4.SignerOptions) {
			// 实际传输路径已按 S3 单次转义，签名必须使用完全相同的线上路径。
			options.DisableURIPathEscaping = true
		}),
		pool: &http.Transport{
			DialContext:            dialer.DialContext,
			ForceAttemptHTTP2:      true,
			MaxIdleConns:           32,
			MaxIdleConnsPerHost:    16,
			IdleConnTimeout:        90 * time.Second,
			TLSHandshakeTimeout:    min(10*time.Second, options.RequestTimeout),
			MaxResponseHeaderBytes: 32 << 10,
			DisableCompression:     true,
		},
		done: make(chan struct{}),
	}}, nil
}

// objectBucketEndpoint 业务作用：冻结 path-style bucket 路由并限制带认证请求的目标协议。
// 参数说明：
// - raw：原端点，可带已经转义的部署前缀。
// - bucket：已经验证的原 bucket 名称。
// 返回：固定 bucket URL。拒绝 URL 凭据、查询和片段，明文只允许指定的本机地址。
func objectBucketEndpoint(raw, bucket string) (url.URL, error) {
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Opaque != "" || endpoint.ForceQuery ||
		endpoint.RawQuery != "" || strings.Contains(raw, "#") {
		return url.URL{}, ErrObjectConfig
	}
	switch endpoint.Scheme {
	case "http":
		switch endpoint.Hostname() {
		case "localhost", "127.0.0.1", "::1":
		default:
			return url.URL{}, ErrObjectConfig
		}
	case "https":
	default:
		return url.URL{}, ErrObjectConfig
	}
	endpoint.RawPath = strings.TrimSuffix(endpoint.EscapedPath(), "/") + "/" + bucket
	endpoint.Path, err = url.PathUnescape(endpoint.RawPath)
	if err != nil {
		return url.URL{}, ErrObjectConfig
	}
	return *endpoint, nil
}

// validObjectBucket 业务作用：限制 path-style bucket 的可移植命名范围。
// 参数说明：
// - bucket：原 bucket 身份。
// 返回：3 至 63 字节的小写 S3 名称且首尾为字母或数字。连续点及 IPv4 地址拒绝。
func validObjectBucket(bucket string) bool {
	if len(bucket) < 3 || len(bucket) > 63 || strings.Contains(bucket, "..") {
		return false
	}
	for i, ch := range []byte(bucket) {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			continue
		}
		if i == 0 || i == len(bucket)-1 || ch != '-' && ch != '.' {
			return false
		}
	}
	addr, err := netip.ParseAddr(bucket)
	return err != nil || !addr.Is4()
}

// validObjectRegion 业务作用：约束 SigV4 区域作用域，防止注入分隔字段或控制字符。
// 参数说明：
// - region：原签名区域。
// 返回：非空且不超过 64 字节的 ASCII 字母数字和连字符时为真。
func validObjectRegion(region string) bool {
	if len(region) < 1 || len(region) > 64 {
		return false
	}
	for i := range region {
		if ch := region[i]; !(ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-') {
			return false
		}
	}
	return true
}

// ownS3Materials 业务作用：获取有界私有材料并验证它们可安全进入 SigV4 认证。
// 参数说明：
// - ctx：原复制预算。
// - credentials：原访问 ID、密钥、可选会话令牌。
// 返回：独立材料副本。坏输入或中断清除已复制正文，错误不含凭据。
func ownS3Materials(ctx context.Context, credentials S3Credentials) (result s3ObjectMaterials, err error) {
	delivered := false
	defer func() {
		if !delivered {
			result.erase()
		}
	}()
	result.access, err = copyS3Credential(ctx, credentials.AccessKeyID, 128)
	if err != nil {
		return result, err
	}
	result.key, err = copyS3Credential(ctx, credentials.SecretAccessKey, 4096)
	if err != nil {
		return result, err
	}
	for _, ch := range result.access {
		if !(ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_' || ch == '.') {
			return result, ErrObjectConfig
		}
	}
	if credentials.SessionToken != nil {
		result.token, err = copyS3Credential(ctx, credentials.SessionToken, 8192)
		if err != nil {
			return result, err
		}
		for _, ch := range result.token {
			if ch < 0x21 || ch > 0x7e {
				return result, ErrObjectConfig
			}
		}
	}
	delivered = true
	return result, nil
}

// copyS3Credential 业务作用：在复制前限制独立签名材料的实际尺寸，不让非法凭据消耗原对象正文预算。
// 参数说明：
// - ctx：原材料复制预算。
// - source：已验证材料需要借用的原容器。
// - maximum：本字段允许的最大长度。
// 返回：符合边界的独立字节。无效、销毁或超限时拒绝；取消保留原因。
func copyS3Credential(ctx context.Context, source *nasecret.SecretBytes, maximum int) ([]byte, error) {
	if source == nil {
		return nil, ErrObjectConfig
	}
	state := source.Snapshot()
	if state.Destroyed || state.Bytes < 1 || state.Bytes > maximum {
		return nil, ErrObjectConfig
	}
	body, err := source.Copy(ctx)
	if err != nil {
		if cause := ctx.Err(); cause != nil {
			return nil, cause
		}
		return nil, ErrObjectConfig
	}
	return body, nil
}

// erase 业务作用：归还本 store 持有的私有凭据副本，避免退役对象继续保存可复用认证正文。
// 参数说明: 无。
// 返回：无返回值，清除本组件可写缓冲。
func (m *s3ObjectMaterials) erase() {
	clear(m.access)
	clear(m.key)
	clear(m.token)
	*m = s3ObjectMaterials{}
}

// String 业务作用：使对象存储默认诊断不泄露端点、对象键或认证材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s S3ObjectStore) String() string {
	return "naobject.S3ObjectStore"
}

// GoString 业务作用：让详细格式化使用相同的对象存储隐私边界。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s S3ObjectStore) GoString() string {
	return s.String()
}

// LogValue 业务作用：防止记录 store 配置时展开实际认证或原目的。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s S3ObjectStore) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
