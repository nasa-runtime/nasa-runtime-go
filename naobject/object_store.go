package naobject

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxObjectBytes 是有界对象存储允许配置的最大单对象容量。
const MaxObjectBytes = 256 << 20

var (
	ErrObjectKey           = errors.New("naobject: invalid object key")
	ErrObjectConfig        = errors.New("naobject: invalid object store configuration")
	ErrObjectClosed        = errors.New("naobject: object store closed")
	ErrObjectNotFound      = errors.New("naobject: object not found")
	ErrObjectAlreadyExists = errors.New("naobject: object already exists")
	ErrObjectTooLarge      = errors.New("naobject: object exceeds configured capacity")
	ErrObjectTransport     = errors.New("naobject: object transport outcome unknown")
	ErrObjectResponse      = errors.New("naobject: invalid object response")
	ErrObjectChecksum      = errors.New("naobject: object checksum mismatch")
	ErrObjectNoChecksum    = errors.New("naobject: object checksum missing")
)

// ObjectKey 持有相对于 bucket 的已校验原始对象路径。
type ObjectKey struct {
	value string
}

// NewObjectKey 业务作用：冻结严格的相对对象身份，避免将请求解释为根目录或路径回退。
// 参数说明：
// - value：原对象身份，保留大小写及合法字符。
// 返回：非空、最多 1024 字节且不含空段、点特殊段或控制字符时生成稳定 key。
func NewObjectKey(value string) (ObjectKey, error) {
	if len(value) == 0 || len(value) > 1024 || !utf8.ValidString(value) || strings.ContainsFunc(value, unicode.IsControl) {
		return ObjectKey{}, ErrObjectKey
	}
	for _, segment := range strings.Split(value, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return ObjectKey{}, ErrObjectKey
		}
	}
	return ObjectKey{value: strings.Clone(value)}, nil
}

// String 业务作用：交付构造时冻结的原对象身份供宿主关联业务记录。
// 参数说明: 无。
// 返回：原始相对 key，零值为空，不执行 URL 编码。
func (k ObjectKey) String() string {
	return k.value
}

// PutMode 决定允许覆盖或要求原对象不存在。
type PutMode uint8

const (
	Overwrite PutMode = iota
	CreateOnly
)

// PutObject 描述有界上传的固定对象、原正文、可选类型及覆盖约束。
type PutObject struct {
	Key         ObjectKey
	Body        []byte
	ContentType string
	Mode        PutMode
}

// ObjectMetadata 保存对象大小、可选 ETag 和独立 SHA-256 元数据。
type ObjectMetadata struct {
	Key    ObjectKey
	Size   uint64
	ETag   *string
	SHA256 *string
}

// GetObject 保存已经受容量及完整性检查的完整对象。
type GetObject struct {
	Metadata ObjectMetadata
	Body     []byte
}

// ObjectStore 表示有界对象读写与删除，不授予连接池或凭据的所有权。
type ObjectStore interface {
	// Put 业务作用：在原稳定 key 写入一个完整对象，CreateOnly 由服务端原子裁决。
	// 参数说明：
	// - ctx：该对象操作的取消与期限。
	// - request：完整原正文和覆盖约束，调用期间不得改写正文。
	// 返回：原对象大小与元数据，超限、已存在或无法确认结果时失败。
	Put(ctx context.Context, request PutObject) (ObjectMetadata, error)

	// Get 业务作用：有界读取完整对象并按服务合同验证其摘要。
	// 参数说明：
	// - ctx：完整传输与读取预算。
	// - key：已校验的原对象身份。
	// 返回：只有正文完整且符合校验合同才交付，缺失或失败不返回部分正文。
	Get(ctx context.Context, key ObjectKey) (GetObject, error)

	// Head 业务作用：读取有界对象元数据并保留服务端原长度。
	// 参数说明：
	// - ctx：当前查询预算。
	// - key：已校验的原对象身份。
	// 返回：远端存在且元数据有效时交付，不读取正文或验证摘要与正文相同。
	Head(ctx context.Context, key ObjectKey) (ObjectMetadata, error)

	// Delete 业务作用：对原对象执行幂等删除。
	// 参数说明：
	// - ctx：该删除操作的取消与期限。
	// - key：已校验的原对象身份。
	// 返回：远端确认删去或原对象缺席时成功，传输失败不能推断对象仍存在。
	Delete(ctx context.Context, key ObjectKey) error
}

// ObjectSizeError 交付本次已知的越界大小与原容量边界。
type ObjectSizeError struct {
	Actual uint64
	Max    int
}

// Error 业务作用：报告固定安全分类和越界字节数。
// 参数说明: 无。
// 返回：不包含业务对象身份的大小描述。
func (e ObjectSizeError) Error() string {
	return fmt.Sprintf("%s (%d > %d)", ErrObjectTooLarge, e.Actual, e.Max)
}

// Unwrap 业务作用：让调用方识别明确的对象容量拒绝。
// 参数说明: 无。
// 返回：固定对象大小错误。
func (e ObjectSizeError) Unwrap() error {
	return ErrObjectTooLarge
}

// ObjectStatusError 保留非成功 S3 状态，远端错误正文不被读取。
type ObjectStatusError struct {
	StatusCode int
}

// Error 业务作用：只报告原服务状态，不展示服务错误正文、凭据或对象身份。
// 参数说明: 无。
// 返回：固定前缀与已知状态码。
func (e ObjectStatusError) Error() string {
	return fmt.Sprintf("naobject: remote object status %d", e.StatusCode)
}
