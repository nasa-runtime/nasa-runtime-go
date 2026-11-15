package namapper_core

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strconv"
	"strings"
)

const MaxEnumCacheValues = MaxJSONCacheNodes - 1

type EnumListJSONCacheCodecConfig struct {
	MaxBytes  int
	MaxValues int
}

type enumJSONCacheState[T MapperEnumValue] struct {
	mapping   MapperEnum[T]
	maximum   int
	maxValues int
}

// NewEnumJSONCacheCodec 业务作用：为单个业务枚举冻结显式Ordinal JSON合同，数据库与缓存使用同一持久序号。
// 参数说明：
// - mapping：原已准备的一对一i32映射，公开重赋不改变本codec。
// - maxBytes：1至MaxCacheCodecBytes的完整输入与输出上限。
// 返回：仅编码已知稳定序号的原CacheCodec；不调用业务JSON或文本方法、不访问缓存，解码不建议自动回写。
func NewEnumJSONCacheCodec[T MapperEnumValue](mapping *MapperEnum[T], maxBytes int) (*CacheCodec[T], error) {
	if mapping == nil || mapping.state == nil {
		return nil, ErrMapperEnumDefinition
	}
	state := &enumJSONCacheState[T]{
		mapping: *mapping,
		maximum: maxBytes,
	}
	return NewCacheCodec(CacheCodecConfig[T]{
		MaxBytes: maxBytes,
		Encode:   state.encode,
		Decode:   state.decode,
	})
}

// NewEnumListJSONCacheCodec 业务作用：为查询结果集合冻结相同稳定Ordinal数组及容量，避免普通Go枚举数值进入共享缓存。
// 参数说明：
// - mapping：原已准备的共享枚举映射，未知成员不能编码或解码。
// - config：正字节上限及1至MaxEnumCacheValues的集合长度上限，均在构造时固定。
// 返回：用于CacheCodec[[]T]的同步codec；nil与空Go集合都编码为[]，JSON null拒绝，不自动改写历史材料。
func NewEnumListJSONCacheCodec[T MapperEnumValue](mapping *MapperEnum[T], config EnumListJSONCacheCodecConfig) (*CacheCodec[[]T], error) {
	if mapping == nil || mapping.state == nil {
		return nil, ErrMapperEnumDefinition
	}
	if config.MaxValues < 1 || config.MaxValues > MaxEnumCacheValues {
		return nil, ErrCacheCodecInvalid
	}
	state := &enumJSONCacheState[T]{
		mapping:   *mapping,
		maximum:   config.MaxBytes,
		maxValues: config.MaxValues,
	}
	return NewCacheCodec(CacheCodecConfig[[]T]{
		MaxBytes: config.MaxBytes,
		Encode:   state.encodeList,
		Decode:   state.decodeList,
	})
}

// encode 业务作用：只将已声明业务枚举转为规范十进制i32 JSON，绕过业务Marshaler以保留共享持久含义。
// 参数说明：
// - ctx：原codec同步调用context，完整退出与取消复验由外层CacheCodec保留。
// - value：当前业务枚举值，不隐式接纳未知常量。
// 返回：独立整数JSON或固定未知值拒绝，完整字节上限由外层核对，不写入缓存。
func (s *enumJSONCacheState[T]) encode(ctx context.Context, value T) ([]byte, error) {
	ordinal, err := s.mapping.Ordinal(value)
	if err != nil {
		return nil, err
	}
	return strconv.AppendInt(nil, int64(ordinal), 10), nil
}

// decode 业务作用：仅接纳唯一JSON整数及已知i32序号，不能以浮点、负零、字符串或尾随值改变业务状态。
// 参数说明：
// - ctx：原同步预算，外层负责进入和实际退出后的复验。
// - encoded：外层已限制完整字节并提供的独立输入。
// 返回：原声明业务状态；语法/类型不符或未知/超范围拒绝，失败不返回部分值。
func (s *enumJSONCacheState[T]) decode(ctx context.Context, encoded []byte) (T, error) {
	var zero T
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	token, err := decoder.Token()
	if err != nil {
		return zero, ErrJSONCacheInvalid
	}
	if _, err := decoder.Token(); err != io.EOF {
		return zero, ErrJSONCacheInvalid
	}
	return s.value(token)
}

// value 业务作用：从已读JSON数字保留原字面整数合同，先核对完整i32范围再查表，不截断或浮点舍入。
// 参数说明：
// - token：标准JSON解码器读取的单一词元，不包含宿主转换。
// 返回：已知序号的业务值；非数字、负零或浮点表示拒绝，超范围及未知值固定拒绝。
func (s *enumJSONCacheState[T]) value(token any) (T, error) {
	var zero T
	number, valid := token.(json.Number)
	if !valid {
		return zero, ErrJSONCacheInvalid
	}
	text := number.String()
	if text == "-0" || strings.ContainsAny(text, ".eE") {
		return zero, ErrJSONCacheInvalid
	}
	ordinal, err := strconv.ParseInt(text, 10, 32)
	if err != nil {
		return zero, ErrMapperEnumValue
	}
	return s.mapping.FromOrdinal(int32(ordinal))
}

// encodeList 业务作用：在冻结集合与字节预算内生成唯一整数数组，任何未知成员都不能留下可写入的部分编码。
// 参数说明：
// - ctx：原同步codec预算，外层保留完整实际退出。
// - values：调用期间稳定的业务枚举集合，nil按空集合编码。
// 返回：完整数组；长度或字节超量、任意未知值均拒绝，不调用业务编码方法。
func (s *enumJSONCacheState[T]) encodeList(ctx context.Context, values []T) ([]byte, error) {
	if len(values) > s.maxValues || s.maximum < 2 {
		return nil, ErrCacheCodecCapacity
	}
	encoded := []byte{'['}
	for index, value := range values {
		ordinal, err := s.mapping.Ordinal(value)
		if err != nil {
			return nil, err
		}
		if index != 0 {
			encoded = append(encoded, ',')
		}
		encoded = strconv.AppendInt(encoded, int64(ordinal), 10)
		// 始终为最终闭括号预留字节，不让已经超量的前缀继续增长或交给缓存。
		if len(encoded) >= s.maximum {
			return nil, ErrCacheCodecCapacity
		}
	}
	return append(encoded, ']'), nil
}

// decodeList 业务作用：逐项核对有限JSON整数数组，拒绝null、嵌套、未知项和超量材料后才交付完整业务集合。
// 参数说明：
// - ctx：原同步codec预算，不为每项续期。
// - encoded：外层已限制大小的独立输入，不能被解码器或返回值继续引用。
// 返回：完整非nil集合；任何失败返回nil，不交付部分成员，不建议自动回写。
func (s *enumJSONCacheState[T]) decodeList(ctx context.Context, encoded []byte) ([]T, error) {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	opening, err := decoder.Token()
	if err != nil || opening != json.Delim('[') {
		return nil, ErrJSONCacheInvalid
	}
	values := make([]T, 0)
	for decoder.More() {
		// 在读取下一成员和分配结果之前扣除声明上限，输入字节额度不能替代业务集合长度额度。
		if len(values) == s.maxValues {
			return nil, ErrCacheCodecCapacity
		}
		token, err := decoder.Token()
		if err != nil {
			return nil, ErrJSONCacheInvalid
		}
		value, err := s.value(token)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim(']') {
		return nil, ErrJSONCacheInvalid
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, ErrJSONCacheInvalid
	}
	return values, nil
}
