package nabase

import (
	"context"
	"errors"
)

// ErrTranslateContext 表示翻译调用缺少上下文。
var ErrTranslateContext = errors.New("nabase: invalid translation context")

// TranslateRequest 携带实际交给翻译引擎的源语言、目标语言和原文。
type TranslateRequest struct {
	SourceLang string
	TargetLang string
	Text       string
}

// TranslateEngine 由宿主实现词库或远端翻译。共享实例应支持并发翻译。
type TranslateEngine interface {
	// Translate 业务作用：按源语言、目标语言和原文转换文本。
	// 参数说明：
	// - ctx：调用方的取消及期限。
	// - request：完整的翻译请求和原始正文。
	// 返回：已找到的译文及命中标志，无结果或提供者失败由调用方裁决。
	Translate(ctx context.Context, request TranslateRequest) (text string, found bool, err error)
}

// TranslateEngineFunc 将宿主函数适配为翻译引擎。
type TranslateEngineFunc func(context.Context, TranslateRequest) (string, bool, error)

// Translate 业务作用：按原合同委托宿主函数转换文本。
// 参数说明：
// - ctx：调用方传入的真实取消及期限。
// - request：原翻译请求。
// 返回：宿主函数的原译文、空结果或失败，空函数表示没有翻译来源。
func (engine TranslateEngineFunc) Translate(ctx context.Context, request TranslateRequest) (string, bool, error) {
	if engine == nil {
		return "", false, nil
	}
	return engine(ctx, request)
}

// FallbackTranslateEngine 在同一调用范围按固定顺序寻找首个非空白译文。
type FallbackTranslateEngine struct {
	engines []TranslateEngine
}

// NewFallbackTranslateEngine 业务作用：将宿主的翻译引擎优先级固定为可复用的查找链。
// 参数说明：
// - engines：从最高到最低优先级的候选引擎，空项被略过。
// 返回：持有独立引擎列表的回退链。
func NewFallbackTranslateEngine(engines ...TranslateEngine) *FallbackTranslateEngine {
	chain := make([]TranslateEngine, 0, len(engines))
	for _, engine := range engines {
		if engine != nil {
			chain = append(chain, engine)
		}
	}
	return &FallbackTranslateEngine{engines: chain}
}

// Len 业务作用：提供实际可选的引擎规模。
// 参数说明: 无。
// 返回：已冻结的引擎数量，空链为零。
func (chain *FallbackTranslateEngine) Len() int {
	if chain == nil {
		return 0
	}
	return len(chain.engines)
}

// Translate 业务作用：依次尝试翻译引擎，并按同一调用的期限裁决是否还允许继续。
// 参数说明：
// - ctx：覆盖整个回退链的取消及期限。
// - request：各候选共用的原请求。
// 返回：首个已命中的非空白译文。全部失败或缺失时返回未命中，取消后返回上下文错误。
func (chain *FallbackTranslateEngine) Translate(ctx context.Context, request TranslateRequest) (string, bool, error) {
	if ctx == nil {
		return "", false, ErrTranslateContext
	}
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if chain == nil {
		return "", false, nil
	}
	for _, engine := range chain.engines {
		text, found, err := engine.Translate(ctx, request)
		if cause := ctx.Err(); cause != nil {
			// 已过期的调用停止尝试后继引擎，迟到结果也不能冒充有效译文。
			return "", false, cause
		}
		if err == nil && found {
			if text, valid := NonBlank(text); valid {
				return text, true, nil
			}
		}
	}
	return "", false, nil
}
