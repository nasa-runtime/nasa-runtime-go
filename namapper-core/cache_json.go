package namapper_core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

const MaxJSONCacheDepth = 128
const MaxJSONCacheNodes = 1 << 20

var ErrJSONCacheInvalid = errors.New("namapper: invalid JSON cache value")
var ErrJSONCacheCapacity = errors.New("namapper: JSON cache shape capacity exceeded")

type JSONCacheCodecConfig struct {
	MaxBytes int
	MaxDepth int
	MaxNodes int
}

type jsonCacheReader struct {
	decoder      *json.Decoder
	remaining    int
	maximumDepth int
}

// NewJSONCacheCodec 业务作用：冻结显式JSON缓存格式与输入形状预算，沿用强类型codec的实际回调、取消和独立材料责任。
// 参数说明：
// - config：正字节、容器深度和节点上限，分别不得超过MaxCacheCodecBytes、MaxJSONCacheDepth和MaxJSONCacheNodes。
// 返回：固定Go JSON映射的codec；构造不访问缓存、不安装全局codec，不推断业务必填字段或自动回写旧格式。
func NewJSONCacheCodec[T any](config JSONCacheCodecConfig) (*CacheCodec[T], error) {
	if config.MaxDepth < 1 || config.MaxDepth > MaxJSONCacheDepth || config.MaxNodes < 1 || config.MaxNodes > MaxJSONCacheNodes {
		return nil, ErrCacheCodecInvalid
	}
	return NewCacheCodec(CacheCodecConfig[T]{
		MaxBytes: config.MaxBytes,
		Encode: func(ctx context.Context, value T) ([]byte, error) {
			return encodeJSONCache(ctx, config, value)
		},
		Decode: func(ctx context.Context, encoded []byte) (T, error) {
			return decodeJSONCache[T](ctx, config, encoded)
		},
	})
}

// encodeJSONCache 业务作用：按Go JSON类型映射生成完整缓存值，并在交付前拒绝歧义成员及过深或过多节点。
// 参数说明：
// - ctx：原调用context，编码完成后先确认是否还允许继续形状处理。
// - config：入口冻结的字节和形状上限。
// - value：对象图在本次同步编码期间稳定的业务值，宿主JSON或文本方法须自行收敛。
// 返回：完整JSON字节；不兼容类型、宿主编码失败或形状超限保留原因，不执行缓存写入。
func encodeJSONCache[T any](ctx context.Context, config JSONCacheCodecConfig, value T) ([]byte, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(encoded) > config.MaxBytes {
		// 不为已经无法交付的材料再建立形状状态，外层codec统一完成字节容量裁决。
		return encoded, nil
	}
	if err := validateJSONCache(config, encoded); err != nil {
		return nil, err
	}
	return encoded, nil
}

// decodeJSONCache 业务作用：在宿主类型方法之前完整核对缓存JSON的字节语义和形状，再交付独立强类型值。
// 参数说明：
// - ctx：原调用context，完整预检后不为已取消调用再进入宿主类型转换。
// - config：入口冻结的形状上限，字节容量已由外层codec先行确认。
// - encoded：外层提供的独立缓存副本，不作为回写凭证或SQL输入。
// 返回：完整业务值；非法UTF8、单独surrogate、重复成员、尾随值或转换失败返回零值和原因，动态数字使用json.Number保留字面位宽。
func decodeJSONCache[T any](ctx context.Context, config JSONCacheCodecConfig, encoded []byte) (T, error) {
	var value T
	if err := validateJSONCache(config, encoded); err != nil {
		return value, err
	}
	// 完整预检与宿主解码分阶段裁决，取消后不再触发尚未开始的业务类型方法。
	if err := ctx.Err(); err != nil {
		return value, err
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		var zero T
		return zero, err
	}
	return value, nil
}

// validateJSONCache 业务作用：以有界同步词元遍历确认唯一JSON值，避免不同读取者对歧义输入产生不同业务结果。
// 参数说明：
// - config：正容器深度与总值及成员名节点上限。
// - encoded：已经限制字节大小的完整材料。
// 返回：合法且未超预算时nil；输入语义错误或容量拒绝使用稳定类别，不带缓存正文。
func validateJSONCache(config JSONCacheCodecConfig, encoded []byte) error {
	if !utf8.Valid(encoded) || !jsonCacheSurrogates(encoded) {
		return ErrJSONCacheInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	reader := jsonCacheReader{
		decoder:      decoder,
		remaining:    config.MaxNodes,
		maximumDepth: config.MaxDepth,
	}
	if err := reader.value(0); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return ErrJSONCacheInvalid
	}
	return nil
}

// value 业务作用：在进入成员或子容器前扣除固定预算，不让重复成员或深度绕过JSON交付门禁。
// 参数说明：
// - depth：当前值外侧已经进入的容器层数，根容器计第一层。
// 返回：一个完整值已经消费或稳定拒绝；成员名也计节点，关闭分隔符不计节点。
func (r *jsonCacheReader) value(depth int) error {
	if r.remaining == 0 {
		return ErrJSONCacheCapacity
	}
	r.remaining--
	token, err := r.decoder.Token()
	if err != nil {
		return ErrJSONCacheInvalid
	}
	delimiter, container := token.(json.Delim)
	if !container {
		return nil
	}
	if delimiter != '{' && delimiter != '[' {
		return ErrJSONCacheInvalid
	}
	if depth >= r.maximumDepth {
		return ErrJSONCacheCapacity
	}
	var names map[string]struct{}
	closing := json.Delim(']')
	if delimiter == '{' {
		names = make(map[string]struct{})
		closing = '}'
	}
	for r.decoder.More() {
		if names != nil {
			if r.remaining == 0 {
				return ErrJSONCacheCapacity
			}
			r.remaining--
			token, err := r.decoder.Token()
			name, valid := token.(string)
			if err != nil || !valid {
				return ErrJSONCacheInvalid
			}
			if _, duplicate := names[name]; duplicate {
				return ErrJSONCacheInvalid
			}
			names[name] = struct{}{}
		}
		if err := r.value(depth + 1); err != nil {
			return err
		}
	}
	token, err = r.decoder.Token()
	if err != nil || token != closing {
		return ErrJSONCacheInvalid
	}
	return nil
}

// jsonCacheSurrogates 业务作用：在标准JSON解码会替换单独surrogate之前拒绝歧义字符，保留跨读取端一致的文本值。
// 参数说明：
// - encoded：UTF8已经成立的原JSON字节，完整语法仍由JSON解码器确认。
// 返回：所有UTF16转义均成对且字符串闭合时true，不对普通字符串做Unicode归一。
func jsonCacheSurrogates(encoded []byte) bool {
	quoted := false
	for i := 0; i < len(encoded); i++ {
		if !quoted {
			if encoded[i] == '"' {
				quoted = true
			}
			continue
		}
		if encoded[i] == '"' {
			quoted = false
			continue
		}
		if encoded[i] != '\\' {
			continue
		}
		i++
		if i >= len(encoded) {
			return false
		}
		if encoded[i] != 'u' {
			continue
		}
		if i+4 >= len(encoded) {
			return false
		}
		unit, valid := jsonCacheHex(encoded[i+1 : i+5])
		if !valid {
			return false
		}
		i += 4
		if unit >= 0xd800 && unit <= 0xdbff {
			if i+6 >= len(encoded) || encoded[i+1] != '\\' || encoded[i+2] != 'u' {
				return false
			}
			low, valid := jsonCacheHex(encoded[i+3 : i+7])
			if !valid || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		} else if unit >= 0xdc00 && unit <= 0xdfff {
			return false
		}
	}
	return !quoted
}

// jsonCacheHex 业务作用：只把四个合法十六进制字节解释为UTF16转义单元，不放宽字符串转义语法。
// 参数说明：
// - encoded：恰好四字节的转义数字，大小写十六进制等价。
// 返回：完整单元及true；长度或任一数字不合法时false，不带原文错误。
func jsonCacheHex(encoded []byte) (uint16, bool) {
	if len(encoded) != 4 {
		return 0, false
	}
	var value uint16
	for _, digit := range encoded {
		value <<= 4
		switch {
		case digit >= '0' && digit <= '9':
			value |= uint16(digit - '0')
		case digit >= 'a' && digit <= 'f':
			value |= uint16(digit - 'a' + 10)
		case digit >= 'A' && digit <= 'F':
			value |= uint16(digit - 'A' + 10)
		default:
			return 0, false
		}
	}
	return value, true
}
