package namappersqlite

import (
	"context"
	"errors"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrJSONColumn = errors.New("namapper-sqlite: JSON column storage type rejected")

type jsonDecoder[T any] struct {
	column  int
	maximum int
	codec   *core.CacheCodec[T]
}

// NewJSONDecoder 业务作用：纯内存固定JSON文本列、输入形状预算及Go类型映射，把宿主反序列化保留在原Mapper解码责任内。
// 参数说明：
// - column：非负零基列序号，实际列存在性仍由当前Row检查。
// - config：原Core严格JSON codec的正字节、深度及节点预算，不按每次解码重读配置。
// 返回：可直接用于QueryConfig.Decode的同步函数；非法预算或列声明拒绝，不执行SQL或宿主方法，不安装缓存。
func NewJSONDecoder[T any](column int, config core.JSONCacheCodecConfig) (func(context.Context, Row) (T, error), error) {
	if column < 0 {
		return nil, ErrInvalid
	}
	codec, err := core.NewJSONCacheCodec[T](config)
	if err != nil {
		return nil, err
	}
	decoder := &jsonDecoder[T]{
		column:  column,
		maximum: config.MaxBytes,
		codec:   codec,
	}
	return decoder.decode, nil
}

// decode 业务作用：在原Row期限内读取明确Text并完整预检JSON，宿主Unmarshal及全部defer结束前不归还Source责任。
// 参数说明：
// - ctx：原Mapper实际解码context，沿用同一预算且不能重建SQL资格。
// - row：当前受检列读取接口，旧行、越界及读取首错保留原原因。
// 返回：完整T；SQL NULL或其它存储类型拒绝，超量在额外文本复制前拒绝，JSON及宿主原因保持原固定codec壳，不交付部分值。
func (d *jsonDecoder[T]) decode(ctx context.Context, row Row) (T, error) {
	var zero T
	if ctx == nil || row == nil {
		return zero, ErrInvalid
	}
	value, err := row.Value(d.column)
	if err != nil {
		return zero, err
	}
	if value.Kind != sqlite.Text {
		return zero, ErrJSONColumn
	}
	// 原生结果预算仍独立生效，此处先限制目标列，避免为已经不能交付的JSON再建立同等大小副本。
	if len(value.Text) > d.maximum {
		return zero, core.ErrCacheCodecCapacity
	}
	decoded, _, err := d.codec.Decode(ctx, []byte(value.Text))
	if err != nil {
		return zero, err
	}
	return decoded, nil
}
