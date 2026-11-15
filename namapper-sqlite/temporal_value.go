package namappersqlite

import (
	"time"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

// TimestampMicrosSQLValue 业务作用：把同一瞬间规范为UTC微秒文本，避免来源偏移或纳秒尾部改变SQLite参数身份。
// 参数说明：
// - value：标准时间值，移除单调时钟、转UTC后向下截断至微秒；规范年份须为1000至9999。
// 返回：RFC3339 Text参数，UTC偏移固定为+00:00，小数为零、三或六位；越界拒绝，不执行SQL或缓存。
func TimestampMicrosSQLValue(value time.Time) (sqlite.SQLValue, error) {
	return temporalSQLValue(value, core.CacheSQLTimestampMicros)
}

// CalendarDateSQLValue 业务作用：保留输入自身日历日期，避免转UTC后把业务日期移到相邻一天。
// 参数说明：
// - value：仅取原年月日，年份须为1000至9999；时分秒、偏移与单调时钟不参与参数。
// 返回：YYYY-MM-DD Text参数；年份越界拒绝，不创建连接或解释为时间瞬间。
func CalendarDateSQLValue(value time.Time) (sqlite.SQLValue, error) {
	return temporalSQLValue(value, core.CacheSQLCalendarDate)
}

// ClockTimeMicrosSQLValue 业务作用：保留输入自身的一天内钟面时间，明确排除日期、时区转换和持续时长语义。
// 参数说明：
// - value：仅取原时分秒与向下截断至微秒的小数，不限制被忽略的日期年份。
// 返回：HH:MM:SS Text参数，小数为零、三或六位；不含偏移，不执行SQL或隐式类型转换。
func ClockTimeMicrosSQLValue(value time.Time) (sqlite.SQLValue, error) {
	return temporalSQLValue(value, core.CacheSQLClockTimeMicros)
}

// temporalSQLValue 业务作用：沿原显式时间参数合同取得唯一规范值，再按SQLite文本存储边界交付完整参数。
// 参数说明：
// - value：稳定的标准时间值，不接纳宿主Valuer或Stringer。
// - kind：本包三个时间入口固定的Core声明，不从请求推导时间语义。
// 返回：同一规范值的独立Text；绑定、唯一性或预期类型不成立时拒绝，不扩大SQLite缓存参数类型。
func temporalSQLValue(value time.Time, kind core.CacheSQLParameterKind) (sqlite.SQLValue, error) {
	binding, err := core.NewCacheSQLBindings([]core.CacheSQLParameter{{
		Kind: kind,
	}})
	if err != nil {
		return sqlite.SQLValue{}, err
	}
	arguments, err := binding.Bind([]any{value})
	if err != nil {
		return sqlite.SQLValue{}, err
	}
	values, err := arguments.Values()
	if err != nil {
		return sqlite.SQLValue{}, err
	}
	if len(values) != 1 {
		return sqlite.SQLValue{}, ErrInvalid
	}
	var text string
	switch kind {
	case core.CacheSQLTimestampMicros, core.CacheSQLCalendarDate:
		timestamp, valid := values[0].(time.Time)
		if !valid {
			return sqlite.SQLValue{}, ErrInvalid
		}
		layout := "2006-01-02"
		if kind == core.CacheSQLTimestampMicros {
			// 只格式化已规范的UTC值，不能重新使用原偏移或纳秒材料改变同一瞬间的SQL文本。
			layout = "2006-01-02T15:04:05"
			if timestamp.Nanosecond() != 0 {
				layout += ".000000"
				if timestamp.Nanosecond()%int(time.Millisecond) == 0 {
					layout = "2006-01-02T15:04:05.000"
				}
			}
			layout += "+00:00"
		}
		text = timestamp.Format(layout)
	case core.CacheSQLClockTimeMicros:
		clock, valid := values[0].(string)
		if !valid {
			return sqlite.SQLValue{}, ErrInvalid
		}
		text = clock
	default:
		return sqlite.SQLValue{}, ErrInvalid
	}
	return sqlite.SQLValue{
		Kind: sqlite.Text,
		Text: text,
	}, nil
}
