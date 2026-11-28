package naws_proto

import (
	"errors"
	"math"
)

// ErrProtocolField 表示静态布局的字段地址、数量或标签顺序不成立。
var ErrProtocolField = errors.New("proto: invalid static protocol field")

type protocolFieldValue interface {
	bool | int8 | int16 | int32 | int64 | uint16 | float32 | float64 | *string | []byte | []*string
}

type protocolSigned interface {
	int8 | int16 | int32 | int64
}

// ProtocolField 保留静态字段的类型和实际地址，供生成的编解码方法使用。
type ProtocolField struct {
	spec       fieldSpec
	fixedWidth int
	loadBits   func() uint64
	storeBits  func(uint64)
}

// BindProtocolField 业务作用：将已知 Go 结构体字段按精确类型绑定到静态协议布局。
// 参数说明：
// - tag：大于零且不超过 2^61-1 的字段标签。
// - target：当前结构实例的确切字段地址，编解码期间不得并发改写。
// 返回：绑定的静态字段；空地址会在布局校验时拒绝。
func BindProtocolField[T protocolFieldValue](tag uint64, target *T) ProtocolField {
	if target == nil {
		return ProtocolField{}
	}
	switch field := any(target).(type) {
	case **string:
		return ProtocolField{spec: specStr(tag, field)}
	case *[]byte:
		return ProtocolField{spec: specBytes(tag, field)}
	case *[]*string:
		return ProtocolField{spec: specStrArray(tag, field)}
	case *int8:
		return bindSignedProtocolField(tag, kI8, 1, field)
	case *int16:
		return bindSignedProtocolField(tag, kI16, 2, field)
	case *int32:
		return bindSignedProtocolField(tag, kI32, 4, field)
	case *int64:
		return bindSignedProtocolField(tag, kI64, 8, field)
	case *uint16:
		return bindU16ProtocolField(tag, field)
	case *bool:
		return bindBoolProtocolField(tag, field)
	case *float32:
		return bindFloatProtocolField(tag, kF32, 4,
			func() uint64 {
				return uint64(math.Float32bits(*field))
			}, func(bits uint64) {
				*field = math.Float32frombits(uint32(bits))
			})
	case *float64:
		return bindFloatProtocolField(tag, kF64, 8,
			func() uint64 {
				return math.Float64bits(*field)
			}, func(bits uint64) {
				*field = math.Float64frombits(bits)
			})
	default:
		return ProtocolField{}
	}
}

// bindSignedProtocolField 业务作用：为原有符号 Go 类型保留定宽和 zigzag 语义，读入时阻止窄化截断。
// 参数说明：
// - tag：生成布局排序使用的字段身份。
// - typ：对应的静态标量种类。
// - width：定宽模式的实际字节数。
// - target：本次结构的有符号字段地址。
// 返回：支持原两种标量表示的字段合同。
func bindSignedProtocolField[T protocolSigned](tag uint64, typ kind, width int, target *T) ProtocolField {
	return ProtocolField{
		spec: fieldSpec{
			tag:  tag,
			kind: typ,
			writeVal: func(writer *writer) {
				writer.valI64(int64(*target))
			},
			readVal: func(reader *reader) error {
				value, err := reader.readI64()
				if err != nil {
					return err
				}
				narrowed := T(value)
				if int64(narrowed) != value {
					return ErrVarintOverflow
				}
				*target = narrowed
				return nil
			},
		},
		fixedWidth: width,
		loadBits: func() uint64 {
			return uint64(int64(*target))
		},
		storeBits: func(bits uint64) {
			*target = T(bits)
		},
	}
}

// bindU16ProtocolField 业务作用：为 16 位无符号字段保留 Java 码元的二进制表示。
// 参数说明：
// - tag：原字段身份。
// - target：接收原 16 位值的地址。
// 返回：定宽小端及无符号 TLV 字段；读入超过 16 位时拒绝。
func bindU16ProtocolField(tag uint64, target *uint16) ProtocolField {
	return ProtocolField{
		spec: fieldSpec{
			tag:  tag,
			kind: kU16,
			writeVal: func(writer *writer) {
				writer.buf = writeVarint(writer.buf, uint64(*target))
			},
			readVal: func(reader *reader) error {
				value, err := reader.readVarint()
				if err != nil {
					return err
				}
				if value > math.MaxUint16 {
					return ErrVarintOverflow
				}
				*target = uint16(value)
				return nil
			},
		},
		fixedWidth: 2,
		loadBits: func() uint64 {
			return uint64(*target)
		},
		storeBits: func(bits uint64) {
			*target = uint16(bits)
		},
	}
}

// bindBoolProtocolField 业务作用：保留静态协议的布尔兼容语义，写出使用零或一。
// 参数说明：
// - tag：原字段身份。
// - target：当前 Go 布尔字段的地址。
// 返回：二进制字段合同；历史非零字节和非零变长数均读取为 true。
func bindBoolProtocolField(tag uint64, target *bool) ProtocolField {
	return ProtocolField{
		spec:       specBool(tag, target),
		fixedWidth: 1,
		loadBits: func() uint64 {
			if *target {
				return 1
			}
			return 0
		},
		storeBits: func(bits uint64) {
			*target = bits != 0
		},
	}
}

// bindFloatProtocolField 业务作用：在静态定宽布局中保留原浮点位，在 TLV 输出时使用 Java 规范 NaN。
// 参数说明：
// - tag：原字段身份。
// - typ：F32 或 F64 对应的线类型。
// - width：固定浮点的实际字节数。
// - load：读取当前字段原位的动作。
// - store：以原位更新当前候选字段的动作。
// 返回：当前浮点字段的静态合同。
func bindFloatProtocolField(tag uint64, typ kind, width int, load func() uint64, store func(uint64)) ProtocolField {
	return ProtocolField{
		spec: fieldSpec{
			tag:  tag,
			kind: typ,
			writeVal: func(writer *writer) {
				bits := load()
				if typ == kF32 && math.IsNaN(float64(math.Float32frombits(uint32(bits)))) {
					bits = 0x7fc00000
				} else if typ == kF64 && math.IsNaN(math.Float64frombits(bits)) {
					bits = 0x7ff8000000000000
				}
				var storage [8]byte
				region := storage[:width]
				fixedWrite(region, bits)
				writer.buf = append(writer.buf, region...)
			},
			readVal: func(reader *reader) error {
				bits, err := reader.readBitmap(width)
				if err != nil {
					return err
				}
				store(bits)
				return nil
			},
		},
		fixedWidth: width,
		loadBits:   load,
		storeBits:  store,
	}
}
