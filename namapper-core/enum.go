package namapper_core

import (
	"errors"
	"log/slog"
)

const MaxMapperEnumMembers = 4096

var ErrMapperEnumDefinition = errors.New("namapper: invalid enum definition")
var ErrMapperEnumValue = errors.New("namapper: unknown enum value or ordinal")

// MapperEnumValue仅接纳整数底层类型的Go业务枚举，序号由显式映射声明，不使用常量排列或类型方法。
type MapperEnumValue interface {
	~int | ~int8 | ~int16 | ~int32 | ~int64 | ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

// MapperEnumMember把Go业务值绑定到数据库与缓存共同保存的稳定有符号32位序号。
type MapperEnumMember[T MapperEnumValue] struct {
	Value   T
	Ordinal int32
}

type MapperEnum[T MapperEnumValue] struct {
	state *mapperEnumState[T]
}

type mapperEnumState[T MapperEnumValue] struct {
	members  []MapperEnumMember[T]
	ordinals map[T]int32
	values   map[int32]T
}

// NewMapperEnum 业务作用：完整预检并冻结业务枚举与稳定持久序号的一对一关系，避免常量重排改变历史数据含义。
// 参数说明：
// - members：1至MaxMapperEnumMembers个显式成员，Go值与Ordinal各自必须唯一，声明顺序不决定编码。
// 返回：独立只读映射；空表、超量或任意重复整体拒绝，无部分映射，不执行宿主方法、IO或全局登记。
func NewMapperEnum[T MapperEnumValue](members []MapperEnumMember[T]) (*MapperEnum[T], error) {
	if len(members) == 0 || len(members) > MaxMapperEnumMembers {
		return nil, ErrMapperEnumDefinition
	}
	state := &mapperEnumState[T]{
		members:  append([]MapperEnumMember[T](nil), members...),
		ordinals: make(map[T]int32, len(members)),
		values:   make(map[int32]T, len(members)),
	}
	for _, member := range state.members {
		if _, exists := state.ordinals[member.Value]; exists {
			return nil, ErrMapperEnumDefinition
		}
		if _, exists := state.values[member.Ordinal]; exists {
			return nil, ErrMapperEnumDefinition
		}
		state.ordinals[member.Value] = member.Ordinal
		state.values[member.Ordinal] = member.Value
	}
	return &MapperEnum[T]{state: state}, nil
}

// Ordinal 业务作用：将已声明Go枚举转换为与数据库及缓存共同使用的稳定整数，不推断未知常量的持久含义。
// 参数说明：
// - value：业务枚举值，零值同样须明确声明。
// 返回：已知成员的有符号32位序号；无效映射或未知值拒绝，不调用String等宿主方法。
func (e *MapperEnum[T]) Ordinal(value T) (int32, error) {
	if e == nil || e.state == nil {
		return 0, ErrMapperEnumDefinition
	}
	ordinal, exists := e.state.ordinals[value]
	if !exists {
		return 0, ErrMapperEnumValue
	}
	return ordinal, nil
}

// FromOrdinal 业务作用：仅按原冻结声明还原已知持久序号，未知历史数据不能被当作Go零值业务状态。
// 参数说明：
// - ordinal：数据库或缓存已经核对为有符号32位的序号，较宽输入应先检查范围再转换。
// 返回：已知成员的原业务值；无效映射或未知序号拒绝，失败零值不代表已解码状态。
func (e *MapperEnum[T]) FromOrdinal(ordinal int32) (T, error) {
	var zero T
	if e == nil || e.state == nil {
		return zero, ErrMapperEnumDefinition
	}
	value, exists := e.state.values[ordinal]
	if !exists {
		return zero, ErrMapperEnumValue
	}
	return value, nil
}

// Members 业务作用：提供原声明的独立只读描述，调用方改写快照不能改变已有编码或解码关系。
// 参数说明: 无。
// 返回：按原声明顺序复制的完整成员；零值与空指针拒绝，不授予运行期增删成员能力。
func (e *MapperEnum[T]) Members() ([]MapperEnumMember[T], error) {
	if e == nil || e.state == nil {
		return nil, ErrMapperEnumDefinition
	}
	return append([]MapperEnumMember[T](nil), e.state.members...), nil
}

// String 业务作用：默认枚举映射展示不输出业务值或持久序号目录。
// 参数说明: 无。
// 返回：固定类型摘要。
func (e MapperEnum[T]) String() string {
	return "namapper_core.MapperEnum"
}

// GoString 业务作用：详细格式化同样保持业务目录私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (e MapperEnum[T]) GoString() string {
	return e.String()
}

// LogValue 业务作用：结构日志不自动枚举业务成员或调用其方法。
// 参数说明: 无。
// 返回：固定摘要值。
func (e MapperEnum[T]) LogValue() slog.Value {
	return slog.StringValue(e.String())
}
