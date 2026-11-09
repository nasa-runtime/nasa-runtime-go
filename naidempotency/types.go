// Package naidempotency 定义带请求指纹和执行租约的幂等裁决，以及有界进程内存储。
// 存储故障必须关闭业务入口；跨进程持久幂等需要与业务写入同一事务的后端。
package naidempotency

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
)

var (
	ErrInvalid         = errors.New("naidempotency: invalid configuration or request")
	ErrInvalidResponse = errors.New("naidempotency: response outside replay policy")
	ErrCapacity        = errors.New("naidempotency: store capacity exhausted")
	ErrEntropy         = errors.New("naidempotency: execution lease unavailable")
)

type RequestFingerprint [32]byte
type ExecutionLease [16]byte

// IdempotencyKey按四个独立字段精确比较，不拼接分隔符、裁剪或改变大小写。
type IdempotencyKey struct {
	Tenant    string
	Subject   string
	RouteID   string
	ClientKey string
}

type StoredHeader struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type StoredResponse struct {
	Status  uint16
	Body    []byte
	Headers []StoredHeader
}

type OutcomeKind uint8

const (
	OutcomeInvalid OutcomeKind = iota
	FirstExecution
	Replay
	ConcurrentInFlight
	FingerprintConflict
)

// IdempotencyOutcome只在Replay时带响应；零值不授予业务执行资格。
type IdempotencyOutcome struct {
	Kind     OutcomeKind
	Response StoredResponse
}

// IdempotencyStore把业务裁决与存储失败分开，错误时不能自行放行业务副作用。
type IdempotencyStore interface {
	// Begin 业务作用：原子取得首次执行资格，或观察重放、在途与指纹冲突。
	// 参数说明：
	// - ctx：本次存储操作期限，不表示业务已完成。
	// - key：精确隔离的请求命名空间。
	// - fingerprint：调用者按请求等价类计算的SHA-256。
	// - lease：本次调用独立生成、不得重用的执行令牌。
	// 返回：只有FirstExecution允许执行；错误或零裁决均不授予资格。
	Begin(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (IdempotencyOutcome, error)
	// Complete 业务作用：只有仍匹配指纹与租约的在途所有者才能保存完成响应。
	// 参数说明：
	// - ctx：本次存储期限。
	// - key：原命名空间。
	// - fingerprint：原请求指纹。
	// - lease：原执行令牌。
	// - response：符合后端重放策略的响应，不包含禁止保存的敏感header。
	// 返回：true表示完成转换已确认；false表示未拥有在途记录，错误时不得推断业务未提交。
	Complete(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease, response StoredResponse) (bool, error)
	// Abort 业务作用：只删除仍属于本指纹及租约的在途占位，不删除完成记录或新所有者。
	// 参数说明：
	// - ctx：本次存储期限。
	// - key：原命名空间。
	// - fingerprint：原请求指纹。
	// - lease：原执行令牌。
	// 返回：true表示删除已确认；false表示不存在、已完成或已换所有者。调用者须先确认业务不会迟到产生副作用。
	Abort(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (bool, error)
}

// Fingerprint 业务作用：对调用者已经规范化的请求等价类计算原始SHA-256，不改变正文语义。
// 参数说明：
// - equivalentRequest：受调用者正文预算约束的确定性字节表示。
// 返回：固定32字节摘要；路由、查询、header等是否属于等价类由宿主决定。
func Fingerprint(equivalentRequest []byte) RequestFingerprint {
	return RequestFingerprint(sha256.Sum256(equivalentRequest))
}

// NewExecutionLease 业务作用：为一次占位生成随机执行权威，阻止旧请求覆盖后来取得的占位。
// 参数说明: 无。
// 返回：独立16字节令牌；熵源失败不交付令牌，也不输出底层错误材料。
func NewExecutionLease() (ExecutionLease, error) {
	var lease ExecutionLease
	if _, err := io.ReadFull(rand.Reader, lease[:]); err != nil {
		observeEntropy(false)
		return ExecutionLease{}, ErrEntropy
	}
	observeEntropy(true)
	return lease, nil
}
