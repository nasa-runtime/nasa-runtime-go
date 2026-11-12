package namapper_core

import (
	"context"
	"errors"
)

const MaxCacheCodecBytes = 16 << 20
const MaxCacheCodecDecodeSteps = 256
const MaxCacheCodecDecodeWorkBytes = 64 << 20

var ErrCacheCodecInvalid = errors.New("namapper: invalid cache codec declaration")
var ErrCacheCodecCapacity = errors.New("namapper: cache codec byte capacity exceeded")
var ErrCacheCodecCompositionCapacity = errors.New("namapper: cache codec composition capacity exceeded")
var ErrCacheCodecFailed = errors.New("namapper: cache codec callback failed")

type CacheCodecConfig[T any] struct {
	MaxBytes     int
	Encode       func(context.Context, T) ([]byte, error)
	Decode       func(context.Context, []byte) (T, error)
	NeedsRewrite func(context.Context, []byte) (bool, error)
}

type CacheCodec[T any] struct {
	state *cacheCodecState[T]
}

type cacheCodecState[T any] struct {
	maximum         int
	encode          func(context.Context, T) ([]byte, error)
	decode          func(context.Context, []byte) (T, error)
	rewrite         func(context.Context, []byte) (bool, error)
	migrate         func(context.Context, []byte) (T, bool, error)
	steps           int
	suppressRewrite bool
}

type cacheCodecFailure struct {
	phase string
	cause error
}

// NewCacheCodec 业务作用：冻结一个查询结果类型的显式编解码职责与字节上限，避免运行时默认编码器改变业务缓存合同。
// 参数说明：
// - config：MaxBytes须为1至MaxCacheCodecBytes，Encode和Decode必填，NeedsRewrite可选；回调闭包自身的状态与并发安全由宿主负责。
// 返回：独立codec声明；无效容量或缺少回调拒绝，不调用宿主函数、不安装全局状态。
func NewCacheCodec[T any](config CacheCodecConfig[T]) (*CacheCodec[T], error) {
	if config.MaxBytes < 1 || config.MaxBytes > MaxCacheCodecBytes || config.Encode == nil || config.Decode == nil {
		return nil, ErrCacheCodecInvalid
	}
	return &CacheCodec[T]{state: &cacheCodecState[T]{
		maximum: config.MaxBytes,
		encode:  config.Encode,
		decode:  config.Decode,
		rewrite: config.NeedsRewrite,
		steps:   1,
	}}, nil
}

// Validate 业务作用：在绑定查询前核对原codec声明，避免通过试运行宿主编码器验证配置。
// 参数说明: 无。
// 返回：有效声明为nil，空或零值为ErrCacheCodecInvalid；不调用宿主函数或访问缓存。
func (c *CacheCodec[T]) Validate() error {
	if c == nil || c.state == nil {
		return ErrCacheCodecInvalid
	}
	return nil
}

// Encode 业务作用：同步取得完整业务缓存编码，核对实际完成、取消与输出预算后交付独立字节。
// 参数说明：
// - ctx：原调用context，不可为空；取消不会提前释放尚未退出的回调责任。
// - value：实际查询结果，回调执行期间的对象图稳定性由宿主负责。
// 返回：基于入口声明的独立编码；空编码合法，失败无部分材料，不执行缓存写入或重试，panic与Goexit保持原语义。
func (c *CacheCodec[T]) Encode(ctx context.Context, value T) ([]byte, error) {
	if c == nil || c.state == nil || ctx == nil {
		return nil, ErrCacheCodecInvalid
	}
	// 本次容量和编码器绑定到入口声明，宿主在回调中改写公开句柄不能切换正在执行的合同。
	state := c.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	encoded, err := state.encode(ctx, value)
	if err = cacheCodecResult(ctx, "encode", err); err != nil {
		return nil, err
	}
	if len(encoded) > state.maximum {
		return nil, ErrCacheCodecCapacity
	}
	// 返回材料独立于宿主复用的编码缓冲；这里只约束交付大小，不能限制宿主回调内部的分配。
	result := make([]byte, len(encoded))
	copy(result, encoded)
	return result, nil
}

// Decode 业务作用：在访问宿主解码器前限制缓存输入，并仅在完整解码成功后判定旧格式是否需要回写。
// 参数说明：
// - ctx：原调用context，不可为空，所有阶段共用同一期限并等待实际回调退出。
// - encoded：调用期间不得修改的原缓存字节；空编码合法，各声明节点按两份完整输入预留64MiB总预算，宿主回调只收到独立副本。
// 返回：基于同一入口声明的业务结果及回写建议；任一阶段失败返回零值与false，不自动加载数据库、回写或重放查询。
func (c *CacheCodec[T]) Decode(ctx context.Context, encoded []byte) (T, bool, error) {
	var zero T
	if c == nil || c.state == nil || ctx == nil {
		return zero, false, ErrCacheCodecInvalid
	}
	// 解码与旧格式判定必须使用同一份原声明，不能因正文修改句柄而改用另一个codec或容量。
	state := c.state
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if len(encoded) > state.maximum {
		return zero, false, ErrCacheCodecCapacity
	}
	if state.steps > 0 && len(encoded) > MaxCacheCodecDecodeWorkBytes/2/state.steps {
		// 整个组合先预算最坏输入复制量，逐层独立的单值上限不能约束深层同时保留的材料。
		return zero, false, ErrCacheCodecCompositionCapacity
	}
	// 先限制输入再分配；解码器可消费自己的缓冲，但不能改变缓存原文或后续旧格式判定的材料。
	decodeInput := make([]byte, len(encoded))
	copy(decodeInput, encoded)
	if state.migrate != nil {
		// 历史格式选择与迁移建议共享同一次真实解码，不能为了判断回写再次运行宿主转换。
		value, rewrite, err := state.migrate(ctx, decodeInput)
		if err = cacheCodecResult(ctx, "decode", err); err != nil {
			return zero, false, err
		}
		return value, rewrite && !state.suppressRewrite, nil
	}
	var rewriteInput []byte
	if state.rewrite != nil {
		rewriteInput = make([]byte, len(encoded))
		copy(rewriteInput, encoded)
	}
	value, err := state.decode(ctx, decodeInput)
	if err = cacheCodecResult(ctx, "decode", err); err != nil {
		return zero, false, err
	}
	if state.rewrite == nil {
		return value, false, nil
	}
	// 解码未确认或原期限已失效时不得进入回写判定，防止失败路径附带新的宿主动作。
	rewrite, err := state.rewrite(ctx, rewriteInput)
	if err = cacheCodecResult(ctx, "rewrite", err); err != nil {
		return zero, false, err
	}
	return value, rewrite, nil
}

// cacheCodecResult 业务作用：在宿主阶段真实退出后合并其错误与原取消事实，默认诊断不展开缓存或宿主错误正文。
// 参数说明：
// - ctx：同一次调用的原context，不刷新期限。
// - phase：本包固定的encode、decode或rewrite阶段。
// - cause：宿主实际返回错误，可为空；显式Unwrap仍保留供业务判断。
// 返回：阶段和取消均成功时nil，否则稳定格式的可解包错误，不自动重试或撤销宿主副作用。
func cacheCodecResult(ctx context.Context, phase string, cause error) error {
	if cause = errors.Join(cause, ctx.Err()); cause != nil {
		return cacheCodecFailure{
			phase: phase,
			cause: cause,
		}
	}
	return nil
}

// Error 业务作用：普通错误诊断只公开固定编解码阶段，保护原缓存与宿主错误中的敏感材料。
// 参数说明: 无。
// 返回：稳定阶段摘要，不格式化底层原因。
func (e cacheCodecFailure) Error() string {
	return "namapper: cache codec " + e.phase + " failed"
}

// Unwrap 业务作用：允许业务显式区分codec失败、宿主原因与取消，不依赖错误文本裁决。
// 参数说明: 无。
// 返回：稳定失败类别和完整原因链；原原因可能包含敏感材料，需由业务自行处理。
func (e cacheCodecFailure) Unwrap() []error {
	return []error{
		ErrCacheCodecFailed,
		e.cause,
	}
}

// GoString 业务作用：详细格式化同样不展开宿主错误或缓存材料。
// 参数说明: 无。
// 返回：与普通错误一致的固定阶段摘要。
func (e cacheCodecFailure) GoString() string {
	return e.Error()
}

// String 业务作用：codec默认诊断不暴露回调、闭包或业务类型材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c CacheCodec[T]) String() string {
	return "namapper_core.CacheCodec"
}

// GoString 业务作用：详细格式化保持codec宿主实现和状态不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c CacheCodec[T]) GoString() string {
	return c.String()
}
