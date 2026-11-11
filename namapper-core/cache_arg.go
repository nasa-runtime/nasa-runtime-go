package namapper_core

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"
)

const MaxCacheArgs = 4096
const MaxCacheArgNameBytes = 64
const MaxCacheArgJSONBytes = 1 << 20
const MaxCacheIdentityJSONBytes = 4 << 20
const MaxCacheHashKeyBytes = 4 + MaxSQLBytes + 65*MaxCacheArgs

var ErrCacheArgInvalid = errors.New("namapper: invalid cache argument")
var ErrCacheIdentityInvalid = errors.New("namapper: invalid cache SQL identity")
var ErrCacheIdentityCapacity = errors.New("namapper: cache identity capacity exceeded")

type CacheArg struct {
	state *cacheArgState
}

type cacheArgState struct {
	name            string
	scalar          string
	scalarAvailable bool
	encoded         []byte
	jsonBytes       int
	valueDepth      int
	valueNodes      int
	digest          [32]byte
}

// CacheNullArg 业务作用：为SQL空值冻结JSON null身份，避免与内容为null的字符串混用缓存。
// 参数说明：
// - name：1至64字节的普通ASCII参数名，不参与默认摘要字段但保留明确参数绑定身份。
// 返回：不可变空值参数或稳定声明拒绝，不访问数据库。
func CacheNullArg(name string) (*CacheArg, error) {
	return newScalarCacheArg(name, []byte("null"), "null")
}

// CacheBoolArg 业务作用：为prepared布尔值冻结与序列化JSON值一致的缓存身份。
// 参数说明：
// - name：明确的有界业务参数名。
// - value：实际绑定的布尔值。
// 返回：不可变参数或稳定声明拒绝，不将布尔值当作字符串。
func CacheBoolArg(name string, value bool) (*CacheArg, error) {
	scalar := strconv.FormatBool(value)
	return newScalarCacheArg(name, []byte(scalar), scalar)
}

// CacheInt64Arg 业务作用：在不经过浮点转换的情况下保留有符号整数的完整JSON缓存身份。
// 参数说明：
// - name：明确的有界业务参数名。
// - value：实际绑定的int64值。
// 返回：完整十进制身份或稳定声明拒绝，最小负数和最大正数均不丢精度。
func CacheInt64Arg(name string, value int64) (*CacheArg, error) {
	scalar := strconv.FormatInt(value, 10)
	return newScalarCacheArg(name, []byte(scalar), scalar)
}

// CacheUint64Arg 业务作用：保留无符号整数的完整JSON身份，不把高位值转成有符号数或浮点数。
// 参数说明：
// - name：明确的有界业务参数名。
// - value：实际绑定的uint64值，数据库是否接受该类型仍由adapter确认。
// 返回：完整十进制身份或稳定声明拒绝，不按原整数位宽添加额外类型标签。
func CacheUint64Arg(name string, value uint64) (*CacheArg, error) {
	scalar := strconv.FormatUint(value, 10)
	return newScalarCacheArg(name, []byte(scalar), scalar)
}

// CacheStringArg 业务作用：按原UTF8字符串的JSON字节冻结身份，保留控制字符、HTML字符和Unicode文本的真实区别。
// 参数说明：
// - name：明确的有界业务参数名。
// - value：实际绑定的合法UTF8字符串，JSON展开后最多MaxCacheArgJSONBytes。
// 返回：不可变参数或稳定拒绝，不裁剪、规范化Unicode或套用HTML转义。
func CacheStringArg(name, value string) (*CacheArg, error) {
	if !orderIdentifier(name, MaxCacheArgNameBytes) {
		return nil, ErrCacheArgInvalid
	}
	size, err := cacheStringSize(value)
	if err != nil {
		return nil, err
	}
	// 展开预算先于分配，控制字符不能以短原文绕过实际JSON材料的上限。
	encoded := appendCacheString(make([]byte, 0, size), value)
	return newScalarCacheArg(name, encoded, value)
}

// cacheStringSize 业务作用：在分配前核实UTF8字符串的完整JSON展开量，统一标量值与对象成员名的编码预算。
// 参数说明：
// - value：本次待编码的原始UTF8字符串，不做Unicode或HTML规范化。
// 返回：含引号与全部控制字符转义的字节数；非法文本或超限拒绝。
func cacheStringSize(value string) (int, error) {
	if len(value) > MaxCacheArgJSONBytes {
		return 0, ErrCacheIdentityCapacity
	}
	if !utf8.ValidString(value) {
		return 0, ErrCacheArgInvalid
	}
	size := 2
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch c {
		case '"', '\\', '\b', '\f', '\n', '\r', '\t':
			size += 2
		default:
			if c < 32 {
				size += 6
			} else {
				size++
			}
		}
		if size > MaxCacheArgJSONBytes {
			return 0, ErrCacheIdentityCapacity
		}
	}
	return size, nil
}

// appendCacheString 业务作用：把受检字符串按共享JSON规则写入有界缓冲，不引入额外HTML转义或调用宿主方法。
// 参数说明：
// - encoded：已经按cacheStringSize及完整值预算预留容量的目标缓冲。
// - value：已经通过长度与UTF8检查的原始字符串。
// 返回：追加完整带引号JSON字符串后的缓冲，不改变原字符串。
func appendCacheString(encoded []byte, value string) []byte {
	encoded = append(encoded, '"')
	const digits = "0123456789abcdef"
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch c {
		case '"', '\\':
			encoded = append(encoded, '\\', c)
		case '\b':
			encoded = append(encoded, '\\', 'b')
		case '\f':
			encoded = append(encoded, '\\', 'f')
		case '\n':
			encoded = append(encoded, '\\', 'n')
		case '\r':
			encoded = append(encoded, '\\', 'r')
		case '\t':
			encoded = append(encoded, '\\', 't')
		default:
			if c < 32 {
				encoded = append(encoded, '\\', 'u', '0', '0', digits[c>>4], digits[c&15])
			} else {
				encoded = append(encoded, c)
			}
		}
	}
	encoded = append(encoded, '"')
	return encoded
}

// newScalarCacheArg 业务作用：保存独立参数名、标量事实与JSON摘要，不让后续调用改变已冻结身份。
// 参数说明：
// - name：需要通过普通ASCII名称门禁的原参数名。
// - encoded：本包受检标量编码器产生的完整JSON字节，调用后不保留原切片。
// - scalar：仅本显式参数持有的原标量文本，不适合普通诊断。
// 返回：不可变身份；非法名称、空编码或超过单参数预算拒绝，不调用宿主编码器或方法。
func newScalarCacheArg(name string, encoded []byte, scalar string) (*CacheArg, error) {
	return freezeCacheArg(name, encoded, scalar, true, 0, 1)
}

// freezeCacheArg 业务作用：统一冻结受检JSON及层级预算，使后续组合只能读取独立材料而不能改变原摘要。
// 参数说明：
// - name：明确的有界参数名。
// - encoded：本包受检编码器产生的完整JSON，调用后不保留原切片。
// - scalar：只有标量可用时保留的原始文本。
// - scalarAvailable：容器不能以空字符串冒充可用于标量处理的值。
// - depth：标量为零，容器为最大子值深度加一。
// - nodes：本值、成员名与各子值按实际出现次数累计的节点数。
// 返回：字节、深度和节点均有界的不可变参数；任一不成立拒绝，不调用宿主编码器。
func freezeCacheArg(name string, encoded []byte, scalar string, scalarAvailable bool, depth, nodes int) (*CacheArg, error) {
	if !orderIdentifier(name, MaxCacheArgNameBytes) || len(encoded) == 0 || depth < 0 || nodes < 1 || scalarAvailable && (depth != 0 || nodes != 1) || !scalarAvailable && depth == 0 {
		return nil, ErrCacheArgInvalid
	}
	if len(encoded) > MaxCacheArgJSONBytes || depth > MaxCacheValueDepth || nodes > MaxCacheValueNodes {
		return nil, ErrCacheIdentityCapacity
	}
	// 原缓冲区不再具有修改已冻结身份的能力，摘要也只基于该独立副本计算。
	frozen := append([]byte(nil), encoded...)
	return &CacheArg{state: &cacheArgState{
		name:            strings.Clone(name),
		scalar:          strings.Clone(scalar),
		scalarAvailable: scalarAvailable,
		encoded:         frozen,
		jsonBytes:       len(frozen),
		valueDepth:      depth,
		valueNodes:      nodes,
		digest:          sha256.Sum256(frozen),
	}}, nil
}

// CacheHashKey 业务作用：以最终prepared SQL和按占位符顺序排列的JSON摘要构造与共享缓存一致的字段身份。
// 参数说明：
// - normalizedSQL：实际发送的完整SQL，1至MaxSQLBytes UTF8字节且无NUL；本函数不再次规范化。
// - args：最多MaxCacheArgs个不可变参数，逻辑JSON总量最多MaxCacheIdentityJSONBytes，调用期间不得修改。
// 返回：sql:原SQL及逐项小写SHA256字段；失败没有部分字段，不返回原参数值或执行、读取缓存。
func CacheHashKey(normalizedSQL string, args []*CacheArg) (string, error) {
	if len(args) > MaxCacheArgs || len(normalizedSQL) > MaxSQLBytes {
		return "", ErrCacheIdentityCapacity
	}
	if len(normalizedSQL) == 0 || !utf8.ValidString(normalizedSQL) || strings.IndexByte(normalizedSQL, 0) >= 0 {
		return "", ErrCacheIdentityInvalid
	}
	states := make([]*cacheArgState, len(args))
	total := 0
	for i, arg := range args {
		if arg == nil || arg.state == nil {
			return "", ErrCacheArgInvalid
		}
		state := arg.state
		total += state.jsonBytes
		if total > MaxCacheIdentityJSONBytes {
			return "", ErrCacheIdentityCapacity
		}
		states[i] = state
	}
	// 全部参数和总量先通过，再发布一个完整字段；名称不额外参与摘要，保持prepared参数JSON值的既有身份。
	var key strings.Builder
	key.Grow(4 + len(normalizedSQL) + 65*len(states))
	key.WriteString("sql:")
	key.WriteString(normalizedSQL)
	var encoded [64]byte
	for _, state := range states {
		hex.Encode(encoded[:], state.digest[:])
		key.WriteByte(':')
		key.Write(encoded[:])
	}
	return key.String(), nil
}

// String 业务作用：默认参数诊断不展开名称、原标量、JSON或可关联的摘要。
// 参数说明: 无。
// 返回：固定类型摘要。
func (a CacheArg) String() string {
	return "namapper_core.CacheArg"
}

// GoString 业务作用：详细格式化同样保护缓存参数的业务材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (a CacheArg) GoString() string {
	return a.String()
}
