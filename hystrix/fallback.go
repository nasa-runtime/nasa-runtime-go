package hystrix

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

// FallbackKind 区分未进入正文的并发拒绝与调用方停止等待两种终态。
type FallbackKind uint8

const (
	BulkheadRejected FallbackKind = iota + 1
	ExecutionTimeout
)

// FallbackCause 保存主结局产生时的实际容量或等待边界。
type FallbackCause struct {
	Kind              FallbackKind
	MaxConcurrent     int
	CurrentInFlight   int64
	Timeout           time.Duration
	Elapsed           time.Duration
	ExecutionAdmitted bool
}

// FallbackContext 保存当前终态所属命令的固定身份及原主结局，不持有执行控制权。
type FallbackContext struct {
	Command           string
	Group             string
	Path              string
	TransactionWeight uint64
	Cause             FallbackCause
}

// FallbackResponse 是由业务同步构造、待原响应路径发布的完整 HTTP 终态。
type FallbackResponse struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

// FallbackDecision 指定业务已完成的响应，为 nil 时使用组件内置响应。
type FallbackDecision struct {
	Response *FallbackResponse
}

// FallbackHandler 同步生成终态，不重新运行主业务。间接调用其它命令应传递收到的 context。
type FallbackHandler func(context.Context, FallbackContext) FallbackDecision

var ErrGlobalFallbackInstalled = errors.New("hystrix: global fallback already installed")

type fallbackEntry struct {
	handle FallbackHandler
}

type globalFallbackContextKey struct{}

var globalFallback atomic.Pointer[fallbackEntry]

// InstallGlobalFallback 业务作用：在独立进程模式冻结唯一的全局终态处理器。
// 参数说明：
// - handler：按固定降级信息同步生成响应的处理器。
// 返回：首次有效安装时为 nil。重复、空处理器或受管代次活跃时拒绝，不替换原归属。
func InstallGlobalFallback(handler FallbackHandler) error {
	if handler == nil {
		return ErrManagedConfiguration
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	if managedCommandOwner != nil {
		// 进程级永久入口不能收纳已有应用代次的材料或运行资源。
		return ErrManagedConflict
	}
	if globalFallback.Load() != nil {
		return ErrGlobalFallbackInstalled
	}
	globalFallback.Store(&fallbackEntry{handle: handler})
	return nil
}

// GlobalFallbackInstalled 业务作用：检查当前进程真实拥有的全局终态入口。
// 参数说明: 无。
// 返回：独立或本应用受管代已经配置时为真，不执行处理器。
func GlobalFallbackInstalled() bool {
	registryMu.Lock()
	defer registryMu.Unlock()
	return globalFallback.Load() != nil || managedCommandOwner != nil && managedCommandOwner.fallback != nil
}

// resolveFallback 业务作用：按局部回调、静态响应、全局处理器及内置响应顺序交付唯一终态。
// 参数说明：
// - ctx：原 HTTP 请求范围，递归终态沿同一上下文拒绝再次进入全局处理器。
// - w：原请求唯一有权发布的响应 writer。
// - cause：已经完成主结局记录的容量或等待证据。
// - count：主结局对应的实际并发拒绝或命令超时已确认，可以登记累计降级。
// 返回：无。全局异常选择内置响应且记录一次失败，不重跑主业务。
func (c *Command) resolveFallback(ctx context.Context, w http.ResponseWriter, cause FallbackCause, count bool) {
	if count {
		c.stats.markFallback()
	}
	local, static := c.rejectFallback, c.rejectBody
	if cause.Kind == ExecutionTimeout {
		local, static = c.timeoutFallback, c.timeoutBody
	}
	if local != nil {
		decision := local(ctx, c.fallbackContext(cause))
		if decision.Response == nil {
			c.writeBuiltinFallback(w, cause.Kind)
			c.stats.recordFallback(true)
		} else if writeFallbackResponse(w, decision.Response) {
			c.stats.recordFallback(true)
		} else {
			c.writeBuiltinFallback(w, cause.Kind)
			c.observeFallbackFailure("invalid_response")
		}
		return
	}
	if static != "" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(static))
		c.stats.recordFallback(true)
		return
	}
	var global FallbackHandler
	if c.managed != nil {
		// 终态使用已经接纳的原命令代配置，迟到响应不会借用下一代处理器。
		global = c.managed.fallback
	} else if entry := globalFallback.Load(); entry != nil {
		global = entry.handle
	}
	if global != nil {
		decision, failure := runGlobalFallback(ctx, global, c.fallbackContext(cause))
		if failure == "" && decision.Response != nil {
			if writeFallbackResponse(w, decision.Response) {
				if count {
					c.stats.markGlobalFallback(fallbackHandled)
				}
				c.stats.recordFallback(true)
				return
			}
			failure = "invalid_response"
		}
		if failure != "" {
			if count {
				c.stats.markGlobalFallback(fallbackFailed)
			}
			c.observeFallbackFailure(failure)
			c.writeBuiltinFallback(w, cause.Kind)
			return
		}
		if count {
			c.stats.markGlobalFallback(fallbackBuiltin)
		}
	}
	c.writeBuiltinFallback(w, cause.Kind)
	c.stats.recordFallback(true)
}

// fallbackContext 业务作用：冻结原命令的统计身份及主结局证据，供终态逻辑独立读取。
// 参数说明：
// - cause：本次真实发生的容量拒绝或等待结束。
// 返回：当前路由、分组及权重的稳定副本，不读取请求正文。
func (c *Command) fallbackContext(cause FallbackCause) FallbackContext {
	c.pathMu.RLock()
	path := c.path
	c.pathMu.RUnlock()
	if path == "" {
		path = c.name
	}
	return FallbackContext{
		Command:           c.name,
		Group:             c.group,
		Path:              path,
		TransactionWeight: c.tpsWeight,
		Cause:             cause,
	}
}

// runGlobalFallback 业务作用：在同一请求的终态链中最多进入一次全局处理器。
// 参数说明：
// - ctx：沿嵌套调用传递的原终态上下文。
// - handler：已经冻结的原代处理器。
// - input：本次命令及主结局的稳定证据。
// 返回：处理器决定或固定失败类别；递归和 panic 使用内置终态，原错误材料不外泄。
func runGlobalFallback(ctx context.Context, handler FallbackHandler, input FallbackContext) (decision FallbackDecision, failure string) {
	if ctx.Value(globalFallbackContextKey{}) != nil {
		// 嵌套命令不得再次进入当前全局终态，防止响应选择形成无限递归。
		return FallbackDecision{}, "recursive"
	}
	defer func() {
		if recover() != nil {
			failure = "panicked"
		}
	}()
	return handler(context.WithValue(ctx, globalFallbackContextKey{}, true), input), ""
}

// writeFallbackResponse 业务作用：验证并发布已经同步构造的完整业务终态。
// 参数说明：
// - w：当前真正拥有响应发布权的 writer。
// - response：业务提供的状态、响应头和正文。
// 返回：状态适合作为最终响应且已经交由原 writer 时为真；拒绝时不发布部分响应。
func writeFallbackResponse(w http.ResponseWriter, response *FallbackResponse) bool {
	if response.StatusCode < http.StatusOK || response.StatusCode > 599 {
		return false
	}
	for name, values := range response.Header {
		w.Header()[name] = slices.Clone(values)
	}
	w.WriteHeader(response.StatusCode)
	_, _ = w.Write(response.Body)
	return true
}

// observeFallbackFailure 业务作用：统计一次终态处理失败并按固定原因记录有界诊断。
// 参数说明：
// - reason：固定递归、回调异常或无效响应分类。
// 返回：无。独立统计不改变主业务的并发拒绝或超时事实。
func (c *Command) observeFallbackFailure(reason string) {
	c.stats.recordFallback(false)
	if decision := c.fallbackFault.Failure(); decision.Emit {
		level := nalog.LevelError
		if reason == "recursive" {
			level = nalog.LevelWarn
		}
		c.logger.Log(context.Background(), slog.Level(level), "command fallback declined", "operation", "fallback_failure",
			"reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
