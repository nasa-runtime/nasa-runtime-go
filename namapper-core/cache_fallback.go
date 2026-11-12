package namapper_core

import (
	"context"
	"errors"
)

const MaxFallbackCacheCodecs = 16

var ErrCacheFallbackFailed = errors.New("namapper: all declared cache decoders failed")

type FallbackCacheCodecConfig[T any] struct {
	MaxBytes  int
	Primary   *CacheCodec[T]
	Fallbacks []*CacheCodec[T]
}

type fallbackCacheCodecState[T any] struct {
	codecs []CacheCodec[T]
}

type cacheFallbackFailure struct {
	causes []error
}

// NewFallbackCacheCodec 业务作用：冻结当前写入格式与有界顺序历史读取目录，同一次解码直接给出迁移建议。
// 参数说明：
// - config：MaxBytes为完整输入输出上限；有效Primary必填，最多16个有效Fallbacks，组合的最坏解码路径最多256个声明节点。
// 返回：始终用原Primary编码、读取依次尝试到首个成功的codec；历史命中建议迁移，不运行候选NeedsRewrite，不执行缓存回写或数据库回源。
func NewFallbackCacheCodec[T any](config FallbackCacheCodecConfig[T]) (*CacheCodec[T], error) {
	if config.MaxBytes < 1 || config.MaxBytes > MaxCacheCodecBytes || len(config.Fallbacks) > MaxFallbackCacheCodecs {
		return nil, ErrCacheCodecInvalid
	}
	primary, valid := freezeCachePayloadCodec(config.Primary)
	if !valid {
		return nil, ErrCacheCodecInvalid
	}
	state := &fallbackCacheCodecState[T]{
		codecs: make([]CacheCodec[T], 0, len(config.Fallbacks)+1),
	}
	state.codecs = append(state.codecs, primary)
	steps := 1 + primary.state.steps
	for _, candidate := range config.Fallbacks {
		codec, valid := freezeCachePayloadCodec(candidate)
		if !valid {
			return nil, ErrCacheCodecInvalid
		}
		steps += codec.state.steps
		if steps > MaxCacheCodecDecodeSteps {
			return nil, ErrCacheCodecCompositionCapacity
		}
		state.codecs = append(state.codecs, codec)
	}
	if steps > MaxCacheCodecDecodeSteps {
		return nil, ErrCacheCodecCompositionCapacity
	}
	return &CacheCodec[T]{state: &cacheCodecState[T]{
		maximum: config.MaxBytes,
		encode:  primary.Encode,
		migrate: state.decode,
		steps:   steps,
	}}, nil
}

// decode 业务作用：按冻结顺序读取同一份原材料，首个完整成功决定结果及迁移，原预算取消和异常不会启动后续候选。
// 参数说明：
// - ctx：原执行预算，不刷新期限，候选必须等待真实解码退出。
// - encoded：外层已限制字节并复制的完整输入，各候选再次获得自己的独立副本。
// 返回：当前格式命中为false、历史格式命中为true；全部失败保留有界原原因引用但不格式化，panic和Goexit原样展开。
func (s *fallbackCacheCodecState[T]) decode(ctx context.Context, encoded []byte) (T, bool, error) {
	causes := make([]error, 0, len(s.codecs))
	for index := range s.codecs {
		value, _, err := s.codecs[index].Decode(ctx, encoded)
		if err == nil {
			return value, index != 0, nil
		}
		if ctx.Err() != nil {
			// 预算失效后不能把下一种格式当成新执行机会，也不能以新context重试同一宿主转换。
			var zero T
			return zero, false, err
		}
		causes = append(causes, err)
	}
	var zero T
	return zero, false, cacheFallbackFailure{causes: causes}
}

// Error 业务作用：默认诊断只说明整个固定读取目录失败，不输出宿主原错误或缓存材料。
// 参数说明: 无。
// 返回：固定失败摘要。
func (e cacheFallbackFailure) Error() string {
	return "namapper: all declared cache decoders failed"
}

// Unwrap 业务作用：为业务显式保留每个候选的原失败，不让调用方修改内部失败集合。
// 参数说明: 无。
// 返回：独立的稳定失败类别与候选原因列表；原原因可能敏感，调用方负责处理与脱敏。
func (e cacheFallbackFailure) Unwrap() []error {
	return append([]error{ErrCacheFallbackFailed}, e.causes...)
}

// GoString 业务作用：详细错误格式化保持原候选原因及材料私有。
// 参数说明: 无。
// 返回：固定失败摘要。
func (e cacheFallbackFailure) GoString() string {
	return e.Error()
}
