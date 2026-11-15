package namappersqlite

import (
	"context"
	"errors"
	"time"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrTemporalColumn = errors.New("namapper-sqlite: canonical temporal text rejected")

type temporalDecoder struct {
	column int
	kind   core.CacheSQLParameterKind
}

// NewTimestampMicrosDecoder 业务作用：固定规范UTC微秒时间戳的列位置，避免把任意文本或数值隐式解释为业务瞬间。
// 参数说明：
// - column：非负零基列序号，实际读取仍由原Row令牌核对。
// 返回：供Query或stream使用的同步解码器，只接受TimestampMicrosSQLValue的规范Text，成功得到UTC时间；无效列声明拒绝。
func NewTimestampMicrosDecoder(column int) (func(context.Context, Row) (time.Time, error), error) {
	return newTemporalDecoder(column, core.CacheSQLTimestampMicros)
}

// NewCalendarDateDecoder 业务作用：固定规范日历日期的列位置，保持日期不经过时区转换的业务边界。
// 参数说明：
// - column：非负零基列序号，不按列名猜测时间语义。
// 返回：同步解码器，只接受CalendarDateSQLValue的规范Text，成功得到相同年月日的UTC零时；无效列声明拒绝。
func NewCalendarDateDecoder(column int) (func(context.Context, Row) (time.Time, error), error) {
	return newTemporalDecoder(column, core.CacheSQLCalendarDate)
}

// NewClockTimeMicrosDecoder 业务作用：固定规范钟面时间的列位置，不把时间段或偏移解释为一天内的时分秒。
// 参数说明：
// - column：非负零基列序号，实际列存在性由当前Row检查。
// 返回：同步解码器，只接受ClockTimeMicrosSQLValue的规范Text；时间值锚定UTC公历0年1月1日，只有钟面字段有业务含义。
func NewClockTimeMicrosDecoder(column int) (func(context.Context, Row) (time.Time, error), error) {
	return newTemporalDecoder(column, core.CacheSQLClockTimeMicros)
}

// newTemporalDecoder 业务作用：纯内存冻结列位置及明确的日期时间语义，不在每行重新选择解析政策。
// 参数说明：
// - column：当前声明的非负零基列位置。
// - kind：本包三个日期时间入口固定的原Core参数类型。
// 返回：不执行SQL或宿主方法的解码器；非法列或类型拒绝，不取得Source或原生连接权限。
func newTemporalDecoder(column int, kind core.CacheSQLParameterKind) (func(context.Context, Row) (time.Time, error), error) {
	if column < 0 || kind != core.CacheSQLTimestampMicros && kind != core.CacheSQLCalendarDate && kind != core.CacheSQLClockTimeMicros {
		return nil, ErrInvalid
	}
	decoder := &temporalDecoder{
		column: column,
		kind:   kind,
	}
	return decoder.decode, nil
}

// decode 业务作用：在原Row范围内只解析有界规范Text，完整验证成功后才交付标准时间，不泄露存储原文或宽松解析错误。
// 参数说明：
// - ctx：当前Mapper解码context，实际资格和期限仍由原Row承担，不重建SQL权限。
// - row：当前封闭列读取接口，旧行、越界及读取首错原样保留。
// 返回：相应UTC时间或固定ErrTemporalColumn；SQL NULL、其它存储类型和非规范文本拒绝，不交付部分值。
func (d *temporalDecoder) decode(ctx context.Context, row Row) (time.Time, error) {
	if ctx == nil || row == nil {
		return time.Time{}, ErrInvalid
	}
	stored, err := row.Value(d.column)
	if err != nil {
		return time.Time{}, err
	}
	if stored.Kind != sqlite.Text {
		return time.Time{}, ErrTemporalColumn
	}
	text := stored.Text
	layout := "2006-01-02"
	validLength := len(text) == 10
	switch d.kind {
	case core.CacheSQLTimestampMicros:
		layout = time.RFC3339Nano
		validLength = len(text) == 25 || len(text) == 29 || len(text) == 32
	case core.CacheSQLClockTimeMicros:
		layout = "15:04:05.999999999"
		validLength = len(text) == 8 || len(text) == 12 || len(text) == 15
	}
	// 先限制输入长度，再解析固定语法，任意存储文本不能扩大日期解析的工作或错误材料。
	if !validLength {
		return time.Time{}, ErrTemporalColumn
	}
	value, err := time.Parse(layout, text)
	if err != nil {
		return time.Time{}, ErrTemporalColumn
	}
	value = value.UTC()
	canonical, err := temporalSQLValue(value, d.kind)
	// 标准解析器可接受额外小数或其它偏移，必须与同一显式绑定政策逐字节相等才开放业务值。
	if err != nil || canonical.Text != text {
		return time.Time{}, ErrTemporalColumn
	}
	return value, nil
}
