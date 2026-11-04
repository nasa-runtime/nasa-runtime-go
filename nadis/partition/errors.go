package partition

import (
	"errors"
	"fmt"
	"net"
	"strings"
)

// errors.go —— 本子包的本地 error 类型与哨兵（对照 Rust NasaRedisError 的 partition 相关变体）。
//
// 为什么不复用父包 nedis 的 newErr/wrapRedis：它们是**未导出**符号，子包用不了。本子包
// 自定义 perr（带 kind 分类）+ 哨兵错误，语义对齐 Rust：OwnershipChanged / OperationConflict /
// PublishIndeterminate / OperationInDoubt / ExecutionUnknown / ProtocolMarker / Config 等。
// 用 errors.Is 判定类别（kind 同一即匹配），保留 wrapped 底层 error 供链式诊断。

// errKind 错误分类（对照 Rust NasaRedisError 各变体的 partition 子集）。
type errKind int

const (
	kindConfig               errKind = iota // 配置/状态机非法（含 VersionConflict、无 Park 记录等确定性拒绝）
	kindProtocolMarker                      // 协议/持久状态损坏：fail-closed，人工对账
	kindRedis                               // 底层 redis 错误
	kindCodec                               // 序列化/反序列化失败
	kindOwnershipChanged                    // owner/任期已变更：留 PEL 交新 owner，绝不 Rejected+ACK
	kindOperationConflict                   // 异 operation 撞他宗在途转换：producer 窗口内留 PEL
	kindPublishIndeterminate                // 发布结果不确定（禁自动重发，需 force 或人工）
	kindOperationInDoubt                    // 操作处于不确定终态（*Indeterminate 被普通操作命中）
	kindExecutionUnknown                    // 写出后断线：命令可能已执行，留 marker 可重入
)

// perr 是本子包的统一 error（对照 Rust NasaRedisError）。
type perr struct {
	kind    errKind
	msg     string
	wrapped error
}

func (e *perr) Error() string {
	if e.wrapped != nil {
		return fmt.Sprintf("%s: %s: %v", kindText(e.kind), e.msg, e.wrapped)
	}
	return fmt.Sprintf("%s: %s", kindText(e.kind), e.msg)
}

func (e *perr) Unwrap() error { return e.wrapped }

// Is 让同 kind 的 perr 之间用 errors.Is 匹配（target 为哨兵 perr 时只比 kind）。
func (e *perr) Is(target error) bool {
	var t *perr
	if errors.As(target, &t) {
		return e.kind == t.kind
	}
	return false
}

func kindText(k errKind) string {
	switch k {
	case kindConfig:
		return "配置错误"
	case kindProtocolMarker:
		return "协议标记校验失败"
	case kindRedis:
		return "redis 错误"
	case kindCodec:
		return "编解码失败"
	case kindOwnershipChanged:
		return "owner/任期已变更"
	case kindOperationConflict:
		return "operation 冲突"
	case kindPublishIndeterminate:
		return "发布结果不确定"
	case kindOperationInDoubt:
		return "操作存疑"
	case kindExecutionUnknown:
		return "执行结果不确定(可能已执行)"
	default:
		return "partition 错误"
	}
}

// ── 哨兵错误（errors.Is 判类别用；构造具体错误时用下面的 errXxx 函数）──
var (
	// ErrConfig 配置/状态机非法（确定性拒绝）。
	ErrConfig = &perr{kind: kindConfig}
	// ErrProtocolMarker 协议/持久状态损坏：fail-closed。
	ErrProtocolMarker = &perr{kind: kindProtocolMarker}
	// ErrOwnershipChanged owner/任期已变更：留 PEL 交新 owner。
	ErrOwnershipChanged = &perr{kind: kindOwnershipChanged}
	// ErrOperationConflict 异 operation 撞他宗在途转换：producer 窗口内留 PEL。
	ErrOperationConflict = &perr{kind: kindOperationConflict}
	// ErrPublishIndeterminate 发布结果不确定。
	ErrPublishIndeterminate = &perr{kind: kindPublishIndeterminate}
	// ErrOperationInDoubt 操作处于不确定终态。
	ErrOperationInDoubt = &perr{kind: kindOperationInDoubt}
	// ErrExecutionUnknown 写出后断线，可能已执行。
	ErrExecutionUnknown = &perr{kind: kindExecutionUnknown}
)

func errConfig(format string, a ...any) error {
	return &perr{kind: kindConfig, msg: fmt.Sprintf(format, a...)}
}
func errProtocol(format string, a ...any) error {
	return &perr{kind: kindProtocolMarker, msg: fmt.Sprintf(format, a...)}
}
func errCodec(format string, a ...any) error {
	return &perr{kind: kindCodec, msg: fmt.Sprintf(format, a...)}
}
func errOwnership(format string, a ...any) error {
	return &perr{kind: kindOwnershipChanged, msg: fmt.Sprintf(format, a...)}
}
func errOpConflict(format string, a ...any) error {
	return &perr{kind: kindOperationConflict, msg: fmt.Sprintf(format, a...)}
}
func errPublishIndeterminate(format string, a ...any) error {
	return &perr{kind: kindPublishIndeterminate, msg: fmt.Sprintf(format, a...)}
}
func errInDoubt(format string, a ...any) error {
	return &perr{kind: kindOperationInDoubt, msg: fmt.Sprintf(format, a...)}
}
func errExecUnknown(format string, a ...any) error {
	return &perr{kind: kindExecutionUnknown, msg: fmt.Sprintf(format, a...)}
}
func wrapRedis(err error, format string, a ...any) error {
	return &perr{kind: kindRedis, msg: fmt.Sprintf(format, a...), wrapped: err}
}

// isInfraRetryable 报告该错误是否「基础设施级可重试」（对照 Rust is_infra_retryable）。
// 这类错误不得把命令推进到 Rejected 终态，应保留 PEL 交下一轮/新 owner 重试。
func isInfraRetryable(err error) bool {
	var e *perr
	if !errors.As(err, &e) {
		// 非 perr（裸 redis error）：按底层瞬时性判定。
		return redisIsTransient(err)
	}
	switch e.kind {
	case kindRedis:
		return redisIsTransient(e.wrapped)
	case kindExecutionUnknown:
		// 写出后断线：命令可能已执行；disposition/command 动作幂等，留 PEL 重做安全。
		return true
	case kindOwnershipChanged:
		// owner/任期变更：不是业务失败，留 PEL 交新 owner。
		return true
	case kindOperationConflict:
		// 对照 Rust 第16轮 P2：有专属处置臂，不走通用 infra-retry，消除顺序依赖 → false。
		return false
	default:
		// Config/ProtocolMarker/Codec/OperationInDoubt/PublishIndeterminate：确定性，不重试。
		return false
	}
}

// redisIsTransient 判断底层 redis error 是否瞬时可重试（IO/超时/断连，或服务端
// TRYAGAIN/LOADING/CLUSTERDOWN/MASTERDOWN）。对照父包 nedis.redisIsTransient（go-redis
// 无 is_io_error 等方法，按 net.Error + 服务端 code 前缀判定）。
func redisIsTransient(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	msg := err.Error()
	for _, frag := range []string{"connection refused", "connection reset", "broken pipe",
		"i/o timeout", "EOF", "use of closed network connection", "connection pool timeout"} {
		if strings.Contains(msg, frag) {
			return true
		}
	}
	for _, code := range []string{"TRYAGAIN", "LOADING", "CLUSTERDOWN", "MASTERDOWN"} {
		if strings.HasPrefix(msg, code) {
			return true
		}
	}
	return false
}

// errorsAs 薄封装 errors.As（子包内统一入口，避免每处 import errors）。
func errorsAs(err error, target any) bool { return errors.As(err, target) }

// errorsIs 薄封装 errors.Is。
func errorsIs(err, target error) bool { return errors.Is(err, target) }

// isRedisIOError 判断 redis error 是否传输层错误（IO/超时/断连）——XADD 显式 ID 写出后
// 断线时据此判 ExecutionUnknown（对照 Rust e.is_io_error()||is_timeout()||is_connection_dropped()）。
func isRedisIOError(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	msg := err.Error()
	for _, frag := range []string{"connection refused", "connection reset", "broken pipe",
		"i/o timeout", "EOF", "use of closed network connection", "connection pool timeout"} {
		if strings.Contains(msg, frag) {
			return true
		}
	}
	return false
}
