package namappersqlite

import (
	"context"
	"math"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type enumDecoder[T core.MapperEnumValue] struct {
	mapping core.MapperEnum[T]
	column  int
}

// EnumSQLValue 业务作用：以原共享枚举映射生成明确SQLite整数绑定，不把Go常量值直接当作持久序号。
// 参数说明：
// - mapping：已准备的稳定i32映射，不按方法名或枚举类型另选目录。
// - value：必须已声明的Go业务枚举。
// 返回：原稳定序号的Integer值；无效映射或未知值拒绝，不执行SQL、宿主转换或全局登记。
func EnumSQLValue[T core.MapperEnumValue](mapping *core.MapperEnum[T], value T) (sqlite.SQLValue, error) {
	ordinal, err := mapping.Ordinal(value)
	if err != nil {
		return sqlite.SQLValue{}, err
	}
	return sqlite.SQLValue{
		Kind:    sqlite.Integer,
		Integer: int64(ordinal),
	}, nil
}

// NewEnumDecoder 业务作用：纯内存固定原枚举映射与列位置，供原Mapper解码范围按同一持久合同读取业务状态。
// 参数说明：
// - mapping：已准备的稳定i32映射，公开重赋不改变本解码器。
// - column：非负零基列序号，实际列存在性仍由当前Row检查。
// 返回：可直接用于QueryConfig.Decode的同步解码器；非法配置拒绝，未知序号、非整数、超出i32或行访问失败均不能成功解码。
func NewEnumDecoder[T core.MapperEnumValue](mapping *core.MapperEnum[T], column int) (func(context.Context, Row) (T, error), error) {
	if mapping == nil || column < 0 {
		return nil, ErrInvalid
	}
	frozen := *mapping
	// 此处只验证原映射已经准备，序号0可以未声明，不能据此要求业务提供零状态。
	if _, err := frozen.FromOrdinal(0); err != nil && err != core.ErrMapperEnumValue {
		return nil, err
	}
	decoder := &enumDecoder[T]{
		mapping: frozen,
		column:  column,
	}
	return decoder.decode, nil
}

// decode 业务作用：在原Row有效范围内读取完整整数并核对共享枚举，先检查范围再转换，避免宽整数截断命中其它状态。
// 参数说明：
// - ctx：原Mapper实际解码context，行权限和预算仍由Row持有，不重新建立执行资格。
// - row：本行唯一读取接口，实际调用与全部defer仍由原Source负责等待。
// 返回：已声明业务状态；列错误保留原原因，类型、范围或未知值返回固定枚举拒绝，不输出业务材料。
func (d *enumDecoder[T]) decode(ctx context.Context, row Row) (T, error) {
	var zero T
	if row == nil {
		return zero, ErrInvalid
	}
	value, err := row.Value(d.column)
	if err != nil {
		return zero, err
	}
	if value.Kind != sqlite.Integer || value.Integer < math.MinInt32 || value.Integer > math.MaxInt32 {
		return zero, core.ErrMapperEnumValue
	}
	return d.mapping.FromOrdinal(int32(value.Integer))
}
