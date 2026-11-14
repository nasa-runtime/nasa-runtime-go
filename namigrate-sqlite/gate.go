package namigratesqlite

import (
	"context"
	"errors"
	"log/slog"
	"time"

	core "nasa/namigrate-core"
	"nasa/natx-sqlite"
)

const MaxMigrationTimeoutMS uint64 = 3_600_000
const DefaultMigrationExecutionTimeoutMS uint64 = 30_000

var ErrExecutionTimeout = errors.New("namigrate-sqlite: execution budget invalid")

// MigrationExecutionEvidence只记录本次原生事务事实，不授予重放、续跑或业务开放权限。
type MigrationExecutionEvidence struct {
	Begun           bool
	MayHaveChanged  bool
	CommitAttempted bool
	Committed       bool
	RolledBack      bool
	NativeCode      int32
}

// MigrationGateError保留后端中立分类与原生提交证据；默认格式不展开业务版本或数据库材料。
type MigrationGateError struct {
	details  core.MigrationErrorDetails
	cause    error
	evidence MigrationExecutionEvidence
	native   bool
	prefix   bool
}

// RunGate 业务作用：用默认有限执行预算在业务开放前验证或应用冻结SQLite计划，整批脚本与历史共用原生事务。
// 参数说明：
// - ctx：原取消、期限与SQL身份，业务事务或借用域不能启动独立迁移。
// - source：与业务Mapper相同的原受管Source，不取得关闭权。
// - plan：原冻结正序事务脚本，显式空计划合法。
// - settings：冻结的disabled、validate或apply及1至3600000毫秒锁预算。
// 返回：全部真实收口和最终预算成立才交付完整核心报告；失败无部分应用数，MigrationGateError保留真实Native证据，不自动重试或开放业务。
func RunGate(ctx context.Context, source *natxsqlite.DataSource, plan *MigrationPlan, settings *core.MigrationSettings) (core.MigrationReport, error) {
	return RunGateWithTimeout(ctx, source, plan, settings, DefaultMigrationExecutionTimeoutMS)
}

// RunGateWithTimeout 业务作用：将原冻结计划和模式绑定到同源Native整批门禁，保持原物理事务、来源与最终诊断责任。
// 参数说明：
// - ctx：原总取消与期限，不能借WithoutCancel延长已固定的Native业务预算。
// - source：原受管Source，公开句柄在任何宿主方法前固定。
// - plan：原不可变计划及预先计算的原文摘要，不以独立历史快照授权应用。
// - settings：原不可变模式和锁预算；SQLite只接受1至3600000毫秒，停用也不能跳过声明核对。
// - executionTimeoutMS：确认BEGIN后整批执行的1至3600000毫秒预算，Source总期限与父context仍可收紧。
// 返回：Disabled不取物理连接或读取历史，Validate真实回滚，Apply共同确认提交；任何失败均无成功报告，错误中的Committed=true必须保留且不能据此重放。
func RunGateWithTimeout(ctx context.Context, source *natxsqlite.DataSource, plan *MigrationPlan, settings *core.MigrationSettings, executionTimeoutMS uint64) (core.MigrationReport, error) {
	var original natxsqlite.DataSource
	if source != nil {
		original = *source
	}
	var batch *natxsqlite.MigrationBatch
	if plan != nil && plan.state != nil {
		batch = plan.state.native
	}
	configuration := settings.Snapshot()
	options := natxsqlite.DefaultMigrationRunOptions()
	var declaration *MigrationGateError
	switch {
	case batch == nil || !configuration.Valid:
		declaration = &MigrationGateError{
			details: core.MigrationErrorDetails{Kind: core.InvalidMetadata},
			cause:   ErrInvalid,
		}
	case configuration.LockTimeoutMS < 1 || configuration.LockTimeoutMS > MaxMigrationTimeoutMS:
		declaration = &MigrationGateError{details: core.MigrationErrorDetails{
			Kind:      core.InvalidLockTimeout,
			TimeoutMS: configuration.LockTimeoutMS,
		}}
	case executionTimeoutMS < 1 || executionTimeoutMS > MaxMigrationTimeoutMS:
		declaration = &MigrationGateError{
			details: core.MigrationErrorDetails{Kind: core.Backend},
			cause:   ErrExecutionTimeout,
		}
	}
	if declaration != nil {
		// 无效声明仍经原Source的独立域门禁拒绝，业务Root不能吞配置错误后继续提交；无效选项保证不会取得物理连接。
		options = natxsqlite.MigrationRunOptions{}
	} else {
		options.Apply = configuration.Mode == core.Apply
		options.Disabled = configuration.Mode == core.Disabled
		options.LockTimeout = time.Duration(configuration.LockTimeoutMS) * time.Millisecond
		options.ExecutionTimeout = time.Duration(executionTimeoutMS) * time.Millisecond
	}
	result, err := original.RunMigrations(ctx, batch, options)
	if err != nil {
		failure := gateNativeFailure(err)
		if native, ok := err.(*natxsqlite.MigrationRunError); declaration != nil && ok && (native.Unwrap() == natxsqlite.ErrMigrationOptions || native.Unwrap() == natxsqlite.ErrMigrationBatch) {
			declaration.evidence, declaration.native = failure.evidence, failure.native
			return core.MigrationReport{}, declaration
		}
		return core.MigrationReport{}, failure
	}
	// Native已在原Source责任内完成真实收口、同步日志及最终预算；这里只转换确定字段，不再调用宿主或附加终态IO。
	return core.MigrationReport{
		Mode:     configuration.Mode,
		Embedded: result.Embedded,
		Applied:  result.Applied,
	}, nil
}

// gateNativeFailure 业务作用：只读取框架名义错误以保留核心历史分类与实际Native阶段，不遍历任意宿主错误链。
// 参数说明：
// - cause：原RunMigrations直接返回的固定框架错误。
// 返回：独立安全门禁错误，核心dirty/drift/extra/pending保持，前缀可显式识别；未知宿主原因只作为封闭cause保留。
func gateNativeFailure(cause error) *MigrationGateError {
	failure := &MigrationGateError{
		details: core.MigrationErrorDetails{Kind: core.Backend},
		cause:   cause,
	}
	if native, ok := cause.(*natxsqlite.MigrationRunError); ok {
		failure.native = true
		failure.evidence = MigrationExecutionEvidence{
			Begun:           native.Begun,
			MayHaveChanged:  native.MayHaveChanged,
			CommitAttempted: native.CommitAttempted,
			Committed:       native.Committed,
			RolledBack:      native.RolledBack,
			NativeCode:      native.NativeCode,
		}
		if classified, ok := native.Unwrap().(*core.MigrationError); ok {
			failure.details = classified.Details()
		}
		failure.prefix = native.Unwrap() == natxsqlite.ErrMigrationPrefix
	}
	return failure
}

// Kind 业务作用：交付本次门禁的明确中立分类，不从错误正文猜测数据库阶段。
// 参数说明: 无。
// 返回：原固定分类；nil或零值返回InvalidMetadata。
func (e *MigrationGateError) Kind() core.MigrationErrorKind {
	if e == nil || !e.details.Kind.Valid() {
		return core.InvalidMetadata
	}
	return e.details.Kind
}

// Details 业务作用：显式交付独立分类、业务版本或SQLite锁预算拒绝事实，不授予执行能力。
// 参数说明: 无。
// 返回：独立元数据；SQLite锁上限为一小时，InvalidLockTimeout按本后端上限裁决，而非核心设置容许的一年。
func (e *MigrationGateError) Details() core.MigrationErrorDetails {
	if e == nil {
		return core.MigrationErrorDetails{Kind: core.InvalidMetadata}
	}
	details := e.details
	details.Kind = e.Kind()
	details.Versions = append([]int64(nil), details.Versions...)
	if details.Version != nil {
		version := *details.Version
		details.Version = &version
	}
	return details
}

// Evidence 业务作用：让宿主核对原Native事务的真实阶段，避免把取消或错误返回解释为已回滚。
// 参数说明: 无。
// 返回：独立原生事实及其可用标记；false表示无Native包装证据，Committed=true即使交付失败也不得抹去或重放。
func (e *MigrationGateError) Evidence() (MigrationExecutionEvidence, bool) {
	if e == nil {
		return MigrationExecutionEvidence{}, false
	}
	return e.evidence, e.native
}

// Is 业务作用：支持明确中立分类及连续前缀拒绝匹配，不遍历宿主方法或把Backend等同于提交失败。
// 参数说明：
// - target：核心MigrationErrorKind或本包ErrHistoryPrefix。
// 返回：原分类或明确前缀证据相同才true，其它匹配由业务显式遍历Unwrap。
func (e *MigrationGateError) Is(target error) bool {
	if e == nil {
		return false
	}
	if kind, ok := target.(core.MigrationErrorKind); ok {
		return e.Kind() == kind
	}
	return e.prefix && target == ErrHistoryPrefix
}

// Error 业务作用：默认迁移门禁失败不泄露SQL、描述、路径、版本或任意宿主材料。
// 参数说明: 无。
// 返回：固定中立类别摘要，不代表真实commit或rollback。
func (e *MigrationGateError) Error() string {
	return e.Kind().Error()
}

// String 业务作用：门禁错误的值副本同样不展开私有历史或原错误材料。
// 参数说明: 无。
// 返回：固定类别摘要。
func (e MigrationGateError) String() string {
	return e.Kind().Error()
}

// GoString 业务作用：值或指针的详细格式同样保持迁移材料封闭。
// 参数说明: 无。
// 返回：固定类别摘要。
func (e MigrationGateError) GoString() string {
	return e.String()
}

// LogValue 业务作用：结构化日志不隐式读取门禁元数据或原错误材料。
// 参数说明: 无。
// 返回：固定摘要值。
func (e *MigrationGateError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：让显式授权宿主核对原Native错误或声明拒绝，不以原因文本推断提交结果。
// 参数说明: 无。
// 返回：原封闭原因；nil接收者为nil，普通日志不会遍历。
func (e *MigrationGateError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}
