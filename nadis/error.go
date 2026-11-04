package nadis

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
)

// ErrorKind 是 nedis 错误分类（对照 Rust NasaRedisError 的各变体）。
type ErrorKind int

const (
	// KindConfig 配置错误（profile 缺失、namespace 为空等）——启动期 fail-fast。
	KindConfig ErrorKind = iota
	// KindProtocolMarker 协议标记校验失败：profile/命名配置与既有数据不符。
	KindProtocolMarker
	// KindRedis 底层 redis 错误（连接/命令/服务器返回）。
	KindRedis
	// KindExecutionUnknown 写出后断线——命令可能已执行，框架不透明重试非幂等命令。
	KindExecutionUnknown
	// KindNotExecuted 确定未执行（会话未 execute 即丢弃），可安全重发。
	KindNotExecuted
	// KindStillReentered unlock 时仍有其他重入 permit，服务端锁未释放（本地重入模型）。
	KindStillReentered
	// KindLockNotHeld 当前并未持有该锁（unlock 重复调用 / 锁已 lost）。
	KindLockNotHeld
	// KindLockTimeout 等锁超时。
	KindLockTimeout
	// KindCodec 序列化/反序列化失败。
	KindCodec
	// KindOwnershipChanged owner/任期已变更（partition owner-fence 判定调用者不再是当前 owner）。
	KindOwnershipChanged
	// KindOperationConflict operation 冲突（异 operation_id 撞上他宗在途转换）。
	KindOperationConflict
	// KindPublishIndeterminate 发布结果不确定。
	KindPublishIndeterminate
	// KindOperationInDoubt 操作处于不确定终态。
	KindOperationInDoubt
)

// NedisError 是 nedis 统一错误类型（对照 Rust NasaRedisError）。
// 用 Kind 区分语义，Wrapped 保留底层 error 以便 errors.Is/As 链式判定。
type NedisError struct {
	Kind    ErrorKind
	Msg     string
	Wrapped error
}

func (e *NedisError) Error() string {
	if e.Wrapped != nil {
		return fmt.Sprintf("%s: %s: %v", kindText(e.Kind), e.Msg, e.Wrapped)
	}
	return fmt.Sprintf("%s: %s", kindText(e.Kind), e.Msg)
}

// Unwrap 暴露底层 error，支持 errors.Is/As。
func (e *NedisError) Unwrap() error { return e.Wrapped }

func kindText(k ErrorKind) string {
	switch k {
	case KindConfig:
		return "配置错误"
	case KindProtocolMarker:
		return "协议标记校验失败"
	case KindRedis:
		return "redis 错误"
	case KindExecutionUnknown:
		return "执行结果不确定(可能已执行)"
	case KindNotExecuted:
		return "命令未发送"
	case KindStillReentered:
		return "锁仍被重入持有"
	case KindLockNotHeld:
		return "未持有锁"
	case KindLockTimeout:
		return "等锁超时"
	case KindCodec:
		return "编解码失败"
	case KindOwnershipChanged:
		return "owner/任期已变更"
	case KindOperationConflict:
		return "operation 冲突"
	case KindPublishIndeterminate:
		return "发布结果不确定"
	case KindOperationInDoubt:
		return "操作存疑"
	default:
		return "nedis 错误"
	}
}

// newErr 构造一个带格式化消息的 NedisError（无底层 error）。
func newErr(kind ErrorKind, format string, args ...any) *NedisError {
	return &NedisError{Kind: kind, Msg: fmt.Sprintf(format, args...)}
}

// wrapRedis 把 go-redis 的 error 包成 KindRedis 的 NedisError。
func wrapRedis(err error, format string, args ...any) *NedisError {
	return &NedisError{Kind: KindRedis, Msg: fmt.Sprintf(format, args...), Wrapped: err}
}

// IsInfraRetryable 报告该错误是否为「基础设施级可重试」（连接断/超时/服务端瞬时态）。
//
// 用于管理命令决策（对照 Rust is_infra_retryable）：这类错误不得把命令推进到 Rejected 终态，
// 应保留 PEL 交下一轮或新 owner 重试；反之确定性失败（WRONGTYPE/语法 ERR/NOPERM 等）立即拒绝，
// 绝不空转重试。
func (e *NedisError) IsInfraRetryable() bool {
	switch e.Kind {
	case KindRedis:
		return redisIsTransient(e.Wrapped)
	case KindExecutionUnknown:
		// 写出后断线：命令可能已执行；disposition/command 动作幂等，留 PEL 重做安全。
		return true
	case KindOwnershipChanged:
		// owner/任期变更：不是业务失败，留 PEL 交新 owner。
		return true
	case KindOperationConflict:
		// 返 false（对照 Rust 第16轮 P2）：有专属处置臂，不走通用 infra-retry，消除顺序依赖。
		return false
	default:
		// Config/ProtocolMarker/Parsing/OperationInDoubt/PublishIndeterminate/Lock*/Codec：确定性，不重试。
		return false
	}
}

// redisIsTransient 判断底层 redis error 是否瞬时可重试：
// IO/超时/断连，或服务端 TRYAGAIN/LOADING/CLUSTERDOWN/MASTERDOWN（集群/主从切换暂时态）；
// WRONGTYPE/ERR/NOPERM/CROSSSLOT/EXECABORT/NOSCRIPT 等确定性服务端错误一律不重试。
// 对照 Rust redis_is_transient（go-redis 无 is_io_error 等方法，故按 net.Error + 服务端 code 前缀判定）。
func redisIsTransient(err error) bool {
	if err == nil {
		return false
	}
	// 网络层：超时 / 临时错误 / 连接断开。
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return true
		}
	}
	// EOF 用类型化判定（errors.Is）而非子串匹配："EOF" 子串会把任何含该串的【确定性】服务端
	// 错误误判为瞬时可重试；io.EOF/ErrUnexpectedEOF 才是连接被对端关闭的真瞬时态（go-redis 直接返回它们）。
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := err.Error()
	// 连接被关闭/重置/拒绝等 IO 类（go-redis 把这些包成普通 error，按文本判定；这些片段足够具体不易误判）。
	for _, frag := range []string{"connection refused", "connection reset", "broken pipe",
		"i/o timeout", "use of closed network connection", "connection pool timeout"} {
		if strings.Contains(msg, frag) {
			return true
		}
	}
	// 服务端瞬时态：错误消息以这些 code 前缀开头（go-redis 把服务端错误原样作为 error 文本）。
	for _, code := range []string{"TRYAGAIN", "LOADING", "CLUSTERDOWN", "MASTERDOWN"} {
		if strings.HasPrefix(msg, code) {
			return true
		}
	}
	return false
}
