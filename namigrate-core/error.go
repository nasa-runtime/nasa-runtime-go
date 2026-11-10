package namigrate_core

import "errors"

var ErrInvalid = errors.New("namigrate: invalid migration declaration")

type MigrationErrorKind uint8

const (
	Pending MigrationErrorKind = iota + 1
	Extra
	ChecksumMismatch
	Dirty
	LockTimeout
	DirtyOverrideUnsupported
	InvalidLockTimeout
	InvalidSchema
	SchemaNotFound
	TargetMismatch
	NonTransactionalEvidenceRequired
	CompletionEvidenceMissing
	NonTransactionalTimeout
	Backend
	InvalidMetadata
	Capacity
)

// Valid 业务作用：限制迁移失败为封闭分类，防止未知整数被当成已核实的后端结论。
// 参数说明: 无。
// 返回：已声明失败类别为true，其它值为false。
func (k MigrationErrorKind) Valid() bool {
	return k >= Pending && k <= Capacity
}

// Error 业务作用：输出稳定迁移门禁分类，不泄露SQL、schema、endpoint或原后端原因。
// 参数说明: 无。
// 返回：固定安全文本，非法类别为未确认元数据摘要。
func (k MigrationErrorKind) Error() string {
	switch k {
	case Pending:
		return "namigrate: migrations pending"
	case Extra:
		return "namigrate: applied migrations absent from source"
	case ChecksumMismatch:
		return "namigrate: migration checksum mismatch"
	case Dirty:
		return "namigrate: migration incomplete"
	case LockTimeout:
		return "namigrate: migration lock wait expired"
	case DirtyOverrideUnsupported:
		return "namigrate: dirty override unsupported"
	case InvalidLockTimeout:
		return "namigrate: migration lock budget invalid"
	case InvalidSchema:
		return "namigrate: schema identifier invalid"
	case SchemaNotFound:
		return "namigrate: schema absent"
	case TargetMismatch:
		return "namigrate: migration target mismatch"
	case NonTransactionalEvidenceRequired:
		return "namigrate: nontransactional completion evidence required"
	case CompletionEvidenceMissing:
		return "namigrate: completion evidence absent"
	case NonTransactionalTimeout:
		return "namigrate: nontransactional budget exhausted"
	case Backend:
		return "namigrate: backend operation unconfirmed"
	case Capacity:
		return "namigrate: migration metadata capacity exceeded"
	default:
		return "namigrate: migration metadata unconfirmed"
	}
}

type MigrationErrorDetails struct {
	Kind      MigrationErrorKind
	Version   *int64
	Versions  []int64
	TimeoutMS uint64
}

// MigrationError保留有限迁移事实及显式后端证据，普通诊断只输出固定分类。
type MigrationError struct {
	kind     MigrationErrorKind
	version  *int64
	versions []int64
	timeout  uint64
	cause    error
}

// NewMigrationError 业务作用：让后端交付与已核实失败相符的有限迁移证据，拒绝矛盾的分类字段组合。
// 参数说明：
// - details：稳定类别及其必要版本、严格升序版本集合或预算，不能夹带SQL正文。
// - cause：供授权宿主显式读取的原失败，本函数不调用其方法或展开材料。
// 返回：独立错误事实；非法类别、字段组合、重复版本或超限返回ErrInvalid，不授予续跑或提交权限。
func NewMigrationError(details MigrationErrorDetails, cause error) (*MigrationError, error) {
	if !details.Kind.Valid() || len(details.Versions) > MaxMigrations {
		return nil, ErrInvalid
	}
	valid := false
	switch details.Kind {
	case Pending, Extra:
		valid = details.Version == nil && len(details.Versions) != 0 && details.TimeoutMS == 0
		for i := 1; i < len(details.Versions); i++ {
			if details.Versions[i-1] >= details.Versions[i] {
				valid = false
			}
		}
	case ChecksumMismatch, Dirty, NonTransactionalEvidenceRequired, CompletionEvidenceMissing:
		valid = details.Version != nil && len(details.Versions) == 0 && details.TimeoutMS == 0
	case LockTimeout:
		valid = details.Version == nil && len(details.Versions) == 0 && details.TimeoutMS <= MaxMigrationLockTimeoutMS
	case InvalidLockTimeout:
		valid = details.Version == nil && len(details.Versions) == 0 && (details.TimeoutMS == 0 || details.TimeoutMS > MaxMigrationLockTimeoutMS)
	case NonTransactionalTimeout:
		valid = details.Version != nil && len(details.Versions) == 0 && details.TimeoutMS > 0
	default:
		valid = details.Version == nil && len(details.Versions) == 0 && details.TimeoutMS == 0
	}
	if !valid {
		return nil, ErrInvalid
	}
	return &MigrationError{
		kind:     details.Kind,
		version:  cloneVersion(details.Version),
		versions: append([]int64(nil), details.Versions...),
		timeout:  details.TimeoutMS,
		cause:    cause,
	}, nil
}

// Kind 业务作用：交付稳定迁移门禁类别供宿主明确处理，不从默认错误文本推断状态。
// 参数说明: 无。
// 返回：原类别；空或未构造错误为InvalidMetadata。
func (e *MigrationError) Kind() MigrationErrorKind {
	if e == nil || !e.kind.Valid() {
		return InvalidMetadata
	}
	return e.kind
}

// Details 业务作用：向授权观察者交付独立版本与预算证据，不开放修改原失败对象的路径。
// 参数说明: 无。
// 返回：完整有限事实副本；空错误为InvalidMetadata且无版本，不包含原cause。
func (e *MigrationError) Details() MigrationErrorDetails {
	if e == nil {
		return MigrationErrorDetails{Kind: InvalidMetadata}
	}
	return MigrationErrorDetails{
		Kind:      e.Kind(),
		Version:   cloneVersion(e.version),
		Versions:  append([]int64(nil), e.versions...),
		TimeoutMS: e.timeout,
	}
}

// Error 业务作用：保持原数据库材料和迁移事实不进入默认错误摘要。
// 参数说明: 无。
// 返回：固定安全类别文本，空接收者同样安全。
func (e *MigrationError) Error() string {
	return e.Kind().Error()
}

// String 业务作用：值形式格式化也只展示稳定类别，不调用任意原错误。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e MigrationError) String() string {
	return e.Kind().Error()
}

// GoString 业务作用：详细格式化同样隐藏版本、SQL和后端证据。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e MigrationError) GoString() string {
	return e.String()
}

// Unwrap 业务作用：允许授权宿主显式核对原后端错误，普通门禁不遍历该错误链。
// 参数说明: 无。
// 返回：原cause，空接收者为nil。
func (e *MigrationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：以封闭类型识别迁移失败，不读取任意target或cause的格式化方法。
// 参数说明：
// - target：调用者需要识别的MigrationErrorKind。
// 返回：有效类别精确一致为true，其它原证据由宿主显式读取。
func (e *MigrationError) Is(target error) bool {
	kind, ok := target.(MigrationErrorKind)
	return ok && kind.Valid() && e.Kind() == kind
}
