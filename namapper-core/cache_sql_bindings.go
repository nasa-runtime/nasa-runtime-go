package namapper_core

import (
	"database/sql/driver"
	"errors"
	"log/slog"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

var ErrCacheSQLBindingInvalid = errors.New("namapper: invalid cache SQL binding declaration")
var ErrCacheSQLBindingType = errors.New("namapper: cache SQL value does not match declared binding")

type CacheSQLParameterKind uint8

const (
	CacheSQLBool CacheSQLParameterKind = iota + 1
	CacheSQLInt64
	CacheSQLUint64
	CacheSQLFloat64
	CacheSQLText
	CacheSQLBytes
	CacheSQLTimestampMicros
	CacheSQLJSON
	CacheSQLCalendarDate
	CacheSQLClockTimeMicros
)

type CacheSQLParameter struct {
	Kind     CacheSQLParameterKind
	Nullable bool
}

// CacheSQLBindings 按prepared位置冻结实际SQL参数类型与可空性，不调用宿主转换或选择数据源。
type CacheSQLBindings struct {
	state *cacheSQLBindingState
}

type cacheSQLBindingState struct {
	parameters []CacheSQLParameter
}

// CacheSQLArguments 从同一组规范值保存独立SQL材料及缓存身份，普通诊断不展开参数。
type CacheSQLArguments struct {
	state *cacheSQLArgumentState
}

type cacheSQLArgumentState struct {
	binding    *cacheSQLBindingState
	values     []any
	identities []*CacheArg
}

// cacheSQLCalendarDate保留日历年月日的绑定身份，与同为time.Time的瞬间参数区分。
type cacheSQLCalendarDate struct {
	value time.Time
}

// cacheSQLClockTime保留一天内的钟面时间文本，不把日期或时区隐式送入SQL TIME。
type cacheSQLClockTime struct {
	value string
}

// NewCacheSQLBindings 业务作用：冻结prepared位置的完整参数合同，使SQL规范值与缓存身份只能按同一声明生成。
// 参数说明：
// - parameters：最多4096个位置，Kind必须是有效标量、字节、时间、日历日期或JSON类型；JSON不接受Nullable，其余类型可显式允许SQL NULL；空列表合法。
// 返回：独立绑定声明；无效类型或位置超限拒绝，不调用宿主方法、不执行SQL或缓存。
func NewCacheSQLBindings(parameters []CacheSQLParameter) (*CacheSQLBindings, error) {
	if len(parameters) > MaxCacheArgs {
		return nil, ErrCacheIdentityCapacity
	}
	for _, parameter := range parameters {
		if parameter.Kind < CacheSQLBool || parameter.Kind > CacheSQLClockTimeMicros {
			return nil, ErrCacheSQLBindingInvalid
		}
		// JSON null与SQL NULL的共享摘要相同，但数据库值不同；在声明阶段拒绝混用资格。
		if parameter.Kind == CacheSQLJSON && parameter.Nullable {
			return nil, ErrCacheSQLBindingInvalid
		}
	}
	return &CacheSQLBindings{state: &cacheSQLBindingState{
		parameters: append([]CacheSQLParameter(nil), parameters...),
	}}, nil
}

// ValidateArguments 业务作用：确认规范参数快照来自本次原绑定声明，使SQL适配器和缓存字段不能分别接纳等内容的新声明。
// 参数说明：
// - arguments：由原bindings.Bind生成的完整不可变快照，原句柄的值副本保持同一身份。
// 返回：来源身份一致才nil；空、零值或另一声明拒绝。只验证声明来源，不授予Source、SQL、事务或后续执行资格。
func (b *CacheSQLBindings) ValidateArguments(arguments *CacheSQLArguments) error {
	if b == nil || b.state == nil || arguments == nil || arguments.state == nil {
		return ErrCacheSQLBindingInvalid
	}
	// 类型与正文相同仍不能替代原声明，执行值与摘要必须由同一规范参数组导出。
	if arguments.state.binding != b.state {
		return ErrCacheSQLBindingInvalid
	}
	return nil
}

// Bind 业务作用：先完整核对类型与累计JSON预算，再冻结原声明身份、SQL规范值和不可变缓存参数，非法后项不交付半批。
// 参数说明：
// - args：按位置稳定的实际值；SQL适配器须已在原来源责任内解除指针及Valuer，方法不会自行调用宿主转换。
// 返回：完整独立参数组；声明零值、数量、类型、可空性或预算不成立时拒绝，不分配未通过整批预算的字节正文副本。
func (b *CacheSQLBindings) Bind(args []any) (*CacheSQLArguments, error) {
	if b == nil || b.state == nil {
		return nil, ErrCacheSQLBindingInvalid
	}
	binding := b.state
	parameters := binding.parameters
	if len(args) != len(parameters) {
		return nil, ErrCacheSQLBindingType
	}
	values := make([]any, len(args))
	remaining := MaxCacheIdentityJSONBytes
	for index, parameter := range parameters {
		value, size, err := normalizeCacheSQLValue(parameter, args[index])
		if err != nil {
			return nil, err
		}
		if size > remaining {
			return nil, ErrCacheIdentityCapacity
		}
		remaining -= size
		values[index] = value
	}
	identities := make([]*CacheArg, len(values))
	for index, value := range values {
		name := "p" + strconv.Itoa(index)
		identity, err := cacheSQLValueIdentity(name, value)
		if err != nil {
			return nil, err
		}
		identities[index] = identity
		switch typed := value.(type) {
		case []byte:
			values[index] = append(make([]byte, 0, len(typed)), typed...)
		case string:
			values[index] = strings.Clone(typed)
		}
	}
	return &CacheSQLArguments{state: &cacheSQLArgumentState{
		binding:    binding,
		values:     values,
		identities: identities,
	}}, nil
}

// normalizeCacheSQLValue 业务作用：不用Stringer、Valuer或任意宿主方法判定位置类型，按实际驱动可接收的基础值冻结规范语义。
// 参数说明：
// - parameter：原位置的类型与可空性。
// - value：尚未分配副本的稳定参数，nil字节切片按SQL NULL处理，非nil空切片仍是空字节值。
// 返回：规范基础值、字节视图、规范time.Time、JSON、日期或钟面时间句柄或nil，以及完整JSON大小；不兼容值或超限拒绝。
func normalizeCacheSQLValue(parameter CacheSQLParameter, value any) (any, int, error) {
	if _, callback := value.(driver.Valuer); callback {
		return nil, 0, ErrCacheSQLBindingType
	}
	reflected := reflect.ValueOf(value)
	if value == nil || reflected.Kind() == reflect.Slice && reflected.Type().Elem().Kind() == reflect.Uint8 && reflected.IsNil() {
		if !parameter.Nullable {
			return nil, 0, ErrCacheSQLBindingType
		}
		return nil, 4, nil
	}
	switch parameter.Kind {
	case CacheSQLBool:
		if reflected.Kind() == reflect.Bool {
			boolean := reflected.Bool()
			return boolean, len(strconv.FormatBool(boolean)), nil
		}
	case CacheSQLInt64:
		switch reflected.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			integer := reflected.Int()
			return integer, len(strconv.FormatInt(integer, 10)), nil
		}
	case CacheSQLUint64:
		switch reflected.Kind() {
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			integer := reflected.Uint()
			return integer, len(strconv.FormatUint(integer, 10)), nil
		}
	case CacheSQLFloat64:
		if reflected.Kind() == reflect.Float32 || reflected.Kind() == reflect.Float64 {
			floating := reflected.Float()
			if math.IsNaN(floating) || math.IsInf(floating, 0) {
				return nil, 0, ErrCacheSQLBindingType
			}
			return floating, len(cacheFloat64JSON(floating)), nil
		}
	case CacheSQLText:
		if reflected.Kind() == reflect.String {
			text := reflected.String()
			size, err := cacheStringSize(text)
			return text, size, err
		}
	case CacheSQLBytes:
		if reflected.Kind() == reflect.Slice && reflected.Type().Elem().Kind() == reflect.Uint8 {
			if reflected.Len() > MaxCacheListItems {
				return nil, 0, ErrCacheIdentityCapacity
			}
			view := reflected.Bytes()
			size := 2 + max(0, len(view)-1)
			for _, item := range view {
				size += len(strconv.FormatUint(uint64(item), 10))
			}
			return view, size, nil
		}
	case CacheSQLTimestampMicros:
		if timestamp, ok := value.(time.Time); ok {
			// 数据库共同精度先作用于实际绑定值，再生成身份，避免同一缓存字段代表不同SQL参数。
			canonical := timestamp.UTC().Truncate(time.Microsecond)
			if canonical.Year() < 1000 || canonical.Year() > 9999 {
				return nil, 0, ErrCacheSQLBindingType
			}
			return canonical, len(cacheSQLTimestampText(canonical)) + 2, nil
		}
	case CacheSQLJSON:
		if jsonValue, ok := value.(CacheSQLJSONValue); ok && jsonValue.state != nil {
			return jsonValue, jsonValue.state.jsonBytes, nil
		}
	case CacheSQLCalendarDate:
		if timestamp, ok := value.(time.Time); ok {
			// SQL DATE没有瞬间或时区；保留输入日历年月日，不能先转UTC造成业务日期跨日。
			year, month, day := timestamp.Date()
			if year < 1000 || year > 9999 {
				return nil, 0, ErrCacheSQLBindingType
			}
			return cacheSQLCalendarDate{value: time.Date(year, month, day, 0, 0, 0, 0, time.UTC)}, 12, nil
		}
	case CacheSQLClockTimeMicros:
		if timestamp, ok := value.(time.Time); ok {
			// SQL TIME表示钟面值而非瞬间，忽略日期和偏移，但SQL与摘要必须先采用相同微秒精度。
			clock := cacheSQLClockTimeText(timestamp.Truncate(time.Microsecond))
			return cacheSQLClockTime{value: clock}, len(clock) + 2, nil
		}
	}
	return nil, 0, ErrCacheSQLBindingType
}

// cacheSQLTimestampText 业务作用：以UTC及整组三位小数表达微秒时间，使缓存字符串身份稳定对应同一SQL规范值。
// 参数说明：
// - timestamp：已限定年份、移除单调时钟并截断至微秒的UTC时间。
// 返回：无小数或三位、六位小数的RFC3339字符串，不保留原时区名称或位置对象。
func cacheSQLTimestampText(timestamp time.Time) string {
	layout := "2006-01-02T15:04:05Z"
	if timestamp.Nanosecond() != 0 {
		layout = "2006-01-02T15:04:05.000000Z"
		if timestamp.Nanosecond()%int(time.Millisecond) == 0 {
			layout = "2006-01-02T15:04:05.000Z"
		}
	}
	return timestamp.Format(layout)
}

// cacheSQLClockTimeText 业务作用：把已截断微秒的钟面时间固定为数据库TIME文本及相同缓存身份。
// 参数说明：
// - timestamp：时分秒按输入自身日历读取，不进行时区转换；纳秒已按微秒截断。
// 返回：无小数或三位、六位小数的HH:MM:SS文本，不包含日期或偏移。
func cacheSQLClockTimeText(timestamp time.Time) string {
	layout := "15:04:05"
	if timestamp.Nanosecond() != 0 {
		layout = "15:04:05.000000"
		if timestamp.Nanosecond()%int(time.Millisecond) == 0 {
			layout = "15:04:05.000"
		}
	}
	return timestamp.Format(layout)
}

// cacheSQLValueIdentity 业务作用：把完整预检后的规范SQL值编码为共享JSON摘要，不从任意业务对象另取缓存身份。
// 参数说明：
// - name：本包按prepared位置生成的有界名称，不参与字段摘要。
// - value：整批预算已通过的规范标量、字节、UTC微秒时间、JSON、日期或钟面时间句柄或nil。
// 返回：独立不可变参数；字节值按JSON整数数组编码，与SQL NULL及文本保持区别。
func cacheSQLValueIdentity(name string, value any) (*CacheArg, error) {
	switch typed := value.(type) {
	case nil:
		return CacheNullArg(name)
	case bool:
		return CacheBoolArg(name, typed)
	case int64:
		return CacheInt64Arg(name, typed)
	case uint64:
		return CacheUint64Arg(name, typed)
	case float64:
		return CacheFloat64Arg(name, typed)
	case string:
		return CacheStringArg(name, typed)
	case time.Time:
		return CacheStringArg(name, cacheSQLTimestampText(typed))
	case CacheSQLJSONValue:
		state := typed.state
		return freezeCacheArg(name, state.encoded, state.scalar, state.scalarAvailable, state.valueDepth, state.valueNodes)
	case cacheSQLCalendarDate:
		return CacheStringArg(name, typed.value.Format("2006-01-02"))
	case cacheSQLClockTime:
		return CacheStringArg(name, typed.value)
	case []byte:
		encoded := make([]byte, 0, 2+4*len(typed))
		encoded = append(encoded, '[')
		for index, item := range typed {
			if index != 0 {
				encoded = append(encoded, ',')
			}
			encoded = strconv.AppendUint(encoded, uint64(item), 10)
		}
		encoded = append(encoded, ']')
		return freezeCacheArg(name, encoded, "", false, 1, len(typed)+1)
	}
	return nil, ErrCacheSQLBindingType
}

// Values 业务作用：交付与缓存摘要同源的规范SQL值，业务或驱动改写交付字节不能改变参数组的后续身份。
// 参数说明: 无。
// 返回：基础值、非nil字节切片、规范time.Time或nil组成的独立列表；日期交付UTC零时，JSON及钟面时间交付同源string，字节逐项复制；零值参数组拒绝。
func (a *CacheSQLArguments) Values() ([]any, error) {
	if a == nil || a.state == nil {
		return nil, ErrCacheSQLBindingInvalid
	}
	values := append(make([]any, 0, len(a.state.values)), a.state.values...)
	for index, value := range values {
		if clock, ok := value.(cacheSQLClockTime); ok {
			values[index] = clock.value
		}
		if date, ok := value.(cacheSQLCalendarDate); ok {
			values[index] = date.value
		}
		if jsonValue, ok := value.(CacheSQLJSONValue); ok {
			values[index] = string(jsonValue.state.encoded)
		}
		if encoded, ok := value.([]byte); ok {
			values[index] = append(make([]byte, 0, len(encoded)), encoded...)
		}
	}
	return values, nil
}

// HashKey 业务作用：只用原参数组的不可变身份与最终SQL生成字段，不接受第二份可以偏离实际绑定的缓存参数。
// 参数说明：
// - normalizedSQL：同一适配器实际执行的完整最终SQL，仍受CacheHashKey的UTF8、NUL及字节预算约束。
// 返回：完整共享字段或稳定拒绝；不交付部分字段，不授予SQL、来源或业务权限。
func (a *CacheSQLArguments) HashKey(normalizedSQL string) (string, error) {
	if a == nil || a.state == nil {
		return "", ErrCacheSQLBindingInvalid
	}
	return CacheHashKey(normalizedSQL, a.state.identities)
}

// String 业务作用：默认格式化不展开参数类型、值或摘要材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b CacheSQLBindings) String() string {
	return "namapper_core.CacheSQLBindings"
}

// GoString 业务作用：详细格式化同样保持固定参数合同私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b CacheSQLBindings) GoString() string {
	return b.String()
}

// LogValue 业务作用：结构化日志不遍历参数合同或宿主对象。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b CacheSQLBindings) LogValue() slog.Value {
	return slog.StringValue(b.String())
}

// String 业务作用：默认格式化不展开原SQL参数或缓存摘要。
// 参数说明: 无。
// 返回：固定类型摘要。
func (a CacheSQLArguments) String() string {
	return "namapper_core.CacheSQLArguments"
}

// GoString 业务作用：详细格式化同样保持规范SQL材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (a CacheSQLArguments) GoString() string {
	return a.String()
}

// LogValue 业务作用：结构化日志不遍历实际绑定值及身份。
// 参数说明: 无。
// 返回：固定类型摘要。
func (a CacheSQLArguments) LogValue() slog.Value {
	return slog.StringValue(a.String())
}
