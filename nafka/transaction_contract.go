package nafka

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strings"
	"unicode/utf8"
)

var ErrTransactionConfig = errors.New("Kafka transaction configuration is invalid")

const maxTransactionBytes = 64 << 20

// TransactionIdentity 绑定可跨重启复用的稳定应用、部署槽和工作单元。
type TransactionIdentity struct {
	Application string
	Slot        string
	Owner       string
}

// TransactionalID 业务作用：按共同编码派生可跨语言接管的 Kafka 事务身份。
// 参数说明: 无。
// 返回：由 NSKTXI01 及三个大端长度前缀的原始 UTF-8 字段派生的 SHA-256。空值、NUL、无效 UTF-8 或字段超限时拒绝。
func (i TransactionIdentity) TransactionalID() (string, error) {
	encoded := []byte("NSKTXI01")
	for _, field := range [...]string{i.Application, i.Slot, i.Owner} {
		if !validTransactionText(field) {
			return "", ErrTransactionConfig
		}
		encoded = binary.BigEndian.AppendUint16(encoded, uint16(len(field)))
		encoded = append(encoded, field...)
	}
	digest := sha256.Sum256(encoded)
	return "nasa-tx-" + hex.EncodeToString(digest[:]), nil
}

// validTransactionText 业务作用：核对同一份 Go 字符串在各端都能按原始 UTF-8 字节复现。
// 参数说明：
// - value：应用、部署槽、工作单元或其它已冻结事务身份。
// 返回：非空、无 NUL 且最多 256 字节的合法 UTF-8 为真。
func validTransactionText(value string) bool {
	return value != "" && len(value) <= 256 && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}

// TransactionLimits 限制单批输入、暂存输出、事务时间以及已经确认中止后的重试。
type TransactionLimits struct {
	MaxBatchRecords          uint32
	MaxBatchBytes            uint64
	MaxOutputRecords         uint32
	MaxOutputBytes           uint64
	HandlerTimeoutMillis     uint32
	TransactionTimeoutMillis uint32
	OperationTimeoutMillis   uint32
	MaxAbortedRetries        uint32
	RetryBackoffMillis       uint32
}

// DefaultTransactionLimits 业务作用：提供单个 Kafka 事务工作单元的共同输入、输出和时间预算。
// 参数说明: 无。
// 返回：独立预算，具有 60 秒事务期限及最多三次已确认中止后的重试。
func DefaultTransactionLimits() TransactionLimits {
	return TransactionLimits{
		MaxBatchRecords:          100,
		MaxBatchBytes:            8 << 20,
		MaxOutputRecords:         1000,
		MaxOutputBytes:           16 << 20,
		HandlerTimeoutMillis:     10_000,
		TransactionTimeoutMillis: 60_000,
		OperationTimeoutMillis:   10_000,
		MaxAbortedRetries:        3,
		RetryBackoffMillis:       250,
	}
}

// Validate 业务作用：确保同一个 Kafka 事务预算有界并为回调完成后的原生操作保留时间。
// 参数说明: 无。
// 返回：全部策略处在共同边界且回调与单次原生操作总和小于事务期限时成功。
func (l TransactionLimits) Validate() error {
	if l.MaxBatchRecords < 1 || l.MaxBatchRecords > 4096 ||
		l.MaxOutputRecords < 1 || l.MaxOutputRecords > 4096 ||
		l.MaxBatchBytes < 1 || l.MaxBatchBytes > maxTransactionBytes ||
		l.MaxOutputBytes < 1 || l.MaxOutputBytes > maxTransactionBytes ||
		l.TransactionTimeoutMillis < 1000 || l.TransactionTimeoutMillis > 900_000 ||
		l.HandlerTimeoutMillis == 0 || l.OperationTimeoutMillis == 0 ||
		uint64(l.HandlerTimeoutMillis)+uint64(l.OperationTimeoutMillis) >= uint64(l.TransactionTimeoutMillis) ||
		l.MaxAbortedRetries > 100 || l.RetryBackoffMillis < 10 || l.RetryBackoffMillis > 60_000 {
		return ErrTransactionConfig
	}
	return nil
}
