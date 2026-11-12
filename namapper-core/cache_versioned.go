package namapper_core

import (
	"bytes"
	"context"
	"errors"
)

const MaxCacheCodecNameBytes = 64
const MaxNamedCacheCodecs = 16

const cacheCodecMagic = "namapper:codec:"
const cacheCodecEnvelope = "namapper:codec:v1:"

var ErrCacheEnvelopeInvalid = errors.New("namapper: invalid cache codec envelope")
var ErrCacheEnvelopeUnknown = errors.New("namapper: unknown cache codec envelope or name")

type NamedCacheCodec[T any] struct {
	Name  string
	Codec *CacheCodec[T]
}

type VersionedCacheCodecConfig[T any] struct {
	MaxBytes       int
	Name           string
	Primary        *CacheCodec[T]
	NamedFallbacks []NamedCacheCodec[T]
	LegacyJSON     *JSONCacheCodecConfig
}

type versionedCacheCodecState[T any] struct {
	maximum int
	name    string
	header  []byte
	primary CacheCodec[T]
	named   map[string]CacheCodec[T]
	legacy  *CacheCodec[T]
}

// NewVersionedCacheCodec 业务作用：冻结原强类型codec与具名历史读取目录，统一写入共享协议头并在完整解码后建议旧值迁移。
// 参数说明：
// - config：MaxBytes包含完整头部，名称为1至64字节ASCII字母、数字、点、横线或下划线；最多16个不重名且不同于当前名称的历史codec；LegacyJSON显式提供无头JSON预算；组合最坏解码路径最多256个声明节点。
// 返回：写入namapper:codec:v1:<name>:<payload>的codec；非法或重复声明不调用宿主编码器，nil的LegacyJSON让无头数据交由主codec读取，不表示只接受带头数据。
func NewVersionedCacheCodec[T any](config VersionedCacheCodecConfig[T]) (*CacheCodec[T], error) {
	if config.MaxBytes < 1 || config.MaxBytes > MaxCacheCodecBytes || !validCacheCodecName(config.Name) || len(config.NamedFallbacks) > MaxNamedCacheCodecs {
		return nil, ErrCacheCodecInvalid
	}
	primary, valid := freezeCachePayloadCodec(config.Primary)
	if !valid {
		return nil, ErrCacheCodecInvalid
	}
	header := cacheCodecEnvelope + config.Name + ":"
	if len(header) > config.MaxBytes {
		return nil, ErrCacheCodecInvalid
	}
	state := &versionedCacheCodecState[T]{
		maximum: config.MaxBytes,
		name:    config.Name,
		header:  []byte(header),
		primary: primary,
		named:   make(map[string]CacheCodec[T], len(config.NamedFallbacks)),
	}
	for _, entry := range config.NamedFallbacks {
		if !validCacheCodecName(entry.Name) || entry.Name == state.name {
			return nil, ErrCacheCodecInvalid
		}
		if _, duplicate := state.named[entry.Name]; duplicate {
			return nil, ErrCacheCodecInvalid
		}
		codec, valid := freezeCachePayloadCodec(entry.Codec)
		if !valid {
			return nil, ErrCacheCodecInvalid
		}
		state.named[entry.Name] = codec
	}
	if config.LegacyJSON != nil {
		frozen := *config.LegacyJSON
		legacy, err := NewJSONCacheCodec[T](frozen)
		if err != nil {
			return nil, err
		}
		state.legacy = legacy
	}
	steps := state.primary.state.steps
	for _, codec := range state.named {
		steps = max(steps, codec.state.steps)
	}
	if state.legacy != nil {
		steps = max(steps, state.legacy.state.steps)
	}
	if steps >= MaxCacheCodecDecodeSteps {
		return nil, ErrCacheCodecCompositionCapacity
	}
	codec, err := NewCacheCodec(CacheCodecConfig[T]{
		MaxBytes: state.maximum,
		Encode: func(ctx context.Context, value T) ([]byte, error) {
			return state.encode(ctx, value)
		},
		Decode: func(ctx context.Context, encoded []byte) (T, error) {
			var zero T
			codec, payload, _, err := state.selectPayload(encoded)
			if err != nil {
				return zero, err
			}
			value, _, err := codec.Decode(ctx, payload)
			return value, err
		},
		NeedsRewrite: func(_ context.Context, encoded []byte) (bool, error) {
			_, _, rewrite, err := state.selectPayload(encoded)
			return rewrite, err
		},
	})
	if err != nil {
		return nil, err
	}
	codec.state.steps = steps + 1
	return codec, nil
}

// freezeCachePayloadCodec 业务作用：冻结原payload编码权限，同时由外层协议头独立裁决迁移，避免运行无关的内部回写回调。
// 参数说明：
// - codec：原完整codec句柄。
// 返回：原编码、解码及字节预算的独立声明；内部NeedsRewrite不被转授，零值拒绝，不调用宿主方法。
func freezeCachePayloadCodec[T any](codec *CacheCodec[T]) (CacheCodec[T], bool) {
	if codec == nil || codec.state == nil {
		return CacheCodec[T]{}, false
	}
	frozen := *codec.state
	frozen.rewrite = nil
	frozen.suppressRewrite = true
	return CacheCodec[T]{state: &frozen}, true
}

// encode 业务作用：只用当前原codec编码新值，完整头部和payload满足外层预算后才分配交付材料。
// 参数说明：
// - ctx：原编码预算，回调与头部组合不刷新期限。
// - value：调用期间对象图保持稳定的业务值。
// 返回：完整共享头部及原payload；编码失败或整值超限没有部分输出，不调用历史codec写入。
func (s *versionedCacheCodecState[T]) encode(ctx context.Context, value T) ([]byte, error) {
	payload, err := s.primary.Encode(ctx, value)
	if err != nil {
		return nil, err
	}
	if len(payload) > s.maximum-len(s.header) {
		return nil, ErrCacheCodecCapacity
	}
	encoded := make([]byte, len(s.header)+len(payload))
	copy(encoded, s.header)
	copy(encoded[len(s.header):], payload)
	return encoded, nil
}

// selectPayload 业务作用：先核对协议头，再选择固定具名解码权，未知协议不得降级为无头业务格式。
// 参数说明：
// - encoded：已受外层字节预算约束的完整独立输入。
// 返回：原payload codec、只读载荷及成功解码后的迁移建议；非法头部或未知名称不调用任何宿主回调。
func (s *versionedCacheCodecState[T]) selectPayload(encoded []byte) (*CacheCodec[T], []byte, bool, error) {
	if bytes.HasPrefix(encoded, []byte(cacheCodecEnvelope)) {
		rest := encoded[len(cacheCodecEnvelope):]
		separator := bytes.IndexByte(rest, ':')
		if separator < 0 {
			return nil, nil, false, ErrCacheEnvelopeInvalid
		}
		if separator > MaxCacheCodecNameBytes {
			return nil, nil, false, ErrCacheEnvelopeUnknown
		}
		name := string(rest[:separator])
		payload := rest[separator+1:]
		if name == s.name {
			return &s.primary, payload, false, nil
		}
		if codec, found := s.named[name]; found {
			return &codec, payload, true, nil
		}
		return nil, nil, false, ErrCacheEnvelopeUnknown
	}
	if bytes.HasPrefix(encoded, []byte(cacheCodecMagic)) {
		// 已声明为协议材料的输入不能再尝试JSON或主codec，否则未知协议可能被当作业务值接受。
		return nil, nil, false, ErrCacheEnvelopeUnknown
	}
	if s.legacy != nil {
		return s.legacy, encoded, true, nil
	}
	return &s.primary, encoded, false, nil
}

// validCacheCodecName 业务作用：限制可写入共享头部的启动期名称，排除分隔符歧义和无界保留材料。
// 参数说明：
// - name：当前或历史codec的固定名称。
// 返回：1至64字节ASCII字母、数字、点、横线或下划线为true，不裁剪或规范化名称。
func validCacheCodecName(name string) bool {
	if len(name) < 1 || len(name) > MaxCacheCodecNameBytes {
		return false
	}
	for index := range len(name) {
		value := name[index]
		if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '.' || value == '-' || value == '_') {
			return false
		}
	}
	return true
}
