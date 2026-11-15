package natxsqlite

import (
	"errors"
	"log/slog"
	"math"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"
)

type ValueKind uint8

const (
	Null ValueKind = iota
	Integer
	Real
	Text
	Blob
)

const (
	MaxStatementBytes    = 1024 * 1024
	MaxStatementInput    = 16 * 1024 * 1024
	MaxStatementBindings = 32766
	MaxStatementColumns  = 1024
	MaxStatementRows     = 1000000
	MaxStatementOutput   = 64 * 1024 * 1024
)

var ErrStatement = errors.New("natx-sqlite: invalid statement contract")
var ErrStatementLimit = errors.New("natx-sqlite: statement input limit exceeded")
var ErrStatementResult = errors.New("natx-sqlite: statement result limit exceeded")
var ErrStatementColumns = errors.New("natx-sqlite: result column count rejected")
var ErrStatementAuthority = errors.New("natx-sqlite: statement authority rejected")
var ErrStatementBindings = errors.New("natx-sqlite: statement bindings rejected")
var ErrStatementExecute = errors.New("natx-sqlite: statement execution failed")
var ErrStatementCapacity = errors.New("natx-sqlite: active operation limit exceeded")
var ErrStatementBusy = errors.New("natx-sqlite: native lock wait exhausted")

// SQLValue 是显式SQLite存储类型。只有Kind对应的字段可有值，Null不携带其它材料。
type SQLValue struct {
	Kind    ValueKind
	Integer int64
	Real    float64
	Text    string
	Blob    []byte
}

type StatementOptions struct {
	Write    bool
	Timeout  time.Duration
	MaxRows  int
	MaxBytes int
}

type Statement struct {
	state *statementState
}

type statementState struct {
	sql                string
	values             []SQLValue
	options            StatementOptions
	readonlyCheck      bool
	checkColumns       bool
	resultColumns      int
	stream             *streamPlan
	historyLayout      bool
	historyWrite       uint8
	historyForeignKeys bool
}

type SQLResult struct {
	Columns       []string
	Rows          [][]SQLValue
	ReadOnly      bool
	Changes       int64
	DirectChanges int64
	// MaterializedBytes 是完整结果按原MaxBytes政策已扣费的逻辑字节，包含元数据、行结构及有效载荷，不代表引擎或分配器实际内存。
	MaterializedBytes uint64
}

// ExecutionError 只保存固定失败类别与已开始写入的可能性，不保存SQLite错误正文或SQL材料。
type ExecutionError struct {
	reason         error
	MayHaveWritten bool
}

// DefaultStatementOptions 业务作用：为独立SQL操作提供有限的总执行预算与完整结果容量，不默认授予写入权限。
// 参数说明: 无。
// 返回：只读声明、30秒、10000行及16MiB结果预算，仍须原生prepare确认实际权限与单语句边界。
func DefaultStatementOptions() StatementOptions {
	return StatementOptions{
		Timeout:  30 * time.Second,
		MaxRows:  10000,
		MaxBytes: 16 * 1024 * 1024,
	}
}

// NewStatement 业务作用：在任何context或日志回调前冻结完整SQL、显式类型绑定与工作预算，不提前执行数据库动作。
// 参数说明：
// - sql：完整单语句候选，1MiB内有效UTF-8且无NUL；语句个数与权限由实际SQLite编译确认。
// - values：有序参数元组，匿名?顺序取值，?NNN/$NNN显式选取1基项且不推进匿名位置；BLOB复制后冻结。
// - options：原生执行、锁等待与完整结果消费共享的总预算，写入必须显式声明。
// 返回：独立不可变计划；类型、总输入或预算非法时无部分计划，不执行IO、宿主Marshaler或隐式类型转换。
func NewStatement(sql string, values []SQLValue, options StatementOptions) (*Statement, error) {
	if options.Timeout <= 0 || options.Timeout > time.Minute || options.Timeout%time.Millisecond != 0 || options.MaxRows <= 0 || options.MaxRows > MaxStatementRows || options.MaxBytes <= 0 || options.MaxBytes > MaxStatementOutput {
		return nil, ErrStatement
	}
	if len(sql) == 0 {
		return nil, ErrStatement
	}
	if len(sql) > MaxStatementBytes || len(values) > MaxStatementBindings {
		return nil, ErrStatementLimit
	}
	if !utf8.ValidString(sql) || strings.IndexByte(sql, 0) >= 0 {
		return nil, ErrStatement
	}
	valueBytes := len(values) * int(unsafe.Sizeof(SQLValue{}))
	if valueBytes > MaxStatementInput-len(sql) {
		return nil, ErrStatementLimit
	}
	inputBytes := len(sql) + valueBytes
	for _, value := range values {
		remaining := MaxStatementInput - inputBytes
		if len(value.Text) > remaining || len(value.Blob) > remaining-len(value.Text) {
			return nil, ErrStatementLimit
		}
		if !validSQLValue(value) {
			return nil, ErrStatement
		}
		size := len(value.Text) + len(value.Blob)
		inputBytes += size
	}
	frozen := make([]SQLValue, len(values))
	for index, value := range values {
		frozen[index] = value
		if value.Kind == Blob {
			frozen[index].Blob = append([]byte{}, value.Blob...)
		}
	}
	return &Statement{state: &statementState{
		sql:     sql,
		values:  frozen,
		options: options,
	}}, nil
}

// validSQLValue 业务作用：阻止类型标签与携带材料分歧，避免绑定时静默丢弃字段或把非有限数变成其它存储类型。
// 参数说明：
// - value：尚未冻结的显式SQLite值。
// 返回：仅对应字段携带合法材料时true；文本允许NUL但须UTF-8，BLOB为空仍是BLOB，Null必须为空载荷。
func validSQLValue(value SQLValue) bool {
	if value.Kind > Blob || value.Kind != Integer && value.Integer != 0 || value.Kind != Real && value.Real != 0 || value.Kind != Text && value.Text != "" || value.Kind != Blob && value.Blob != nil {
		return false
	}
	if value.Kind == Real && (math.IsNaN(value.Real) || math.IsInf(value.Real, 0)) {
		return false
	}
	return value.Kind != Text || utf8.ValidString(value.Text)
}

// Options 业务作用：读取计划固定的写入声明与预算，不向调用方开放原SQL或可改写绑定。
// 参数说明: 无。
// 返回：独立选项；零值计划固定拒绝，不执行编译或取得数据库权限。
func (s *Statement) Options() (StatementOptions, error) {
	if s == nil || s.state == nil {
		return StatementOptions{}, ErrStatement
	}
	return s.state.options, nil
}

// Error 业务作用：向上层传播固定执行失败类别，不借错误格式化暴露SQL、绑定、路径或引擎错误正文。
// 参数说明: 无。
// 返回：本包固定摘要，MayHaveWritten须由调用方显式读取以裁决重试与补偿。
func (e *ExecutionError) Error() string {
	if e == nil || e.reason == nil {
		return "natx-sqlite: statement failed"
	}
	return e.reason.Error()
}

// Unwrap 业务作用：让errors.Is识别本包固定失败及取消类别，不接入任意宿主错误链。
// 参数说明: 无。
// 返回：本包构造的固定原始类别；nil接收者返回nil。
func (e *ExecutionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.reason
}

// String 业务作用：默认展示计划时保护原SQL与绑定材料。
// 参数说明: 无。
// 返回：固定摘要，无数据库动作。
func (s Statement) String() string {
	return "natxsqlite.Statement"
}

// GoString 业务作用：详细格式化仍不遍历计划内部材料。
// 参数说明: 无。
// 返回：固定摘要。
func (s Statement) GoString() string {
	return s.String()
}

// LogValue 业务作用：防止结构化日志自动展开原SQL及绑定。
// 参数说明: 无。
// 返回：固定摘要，无IO。
func (s Statement) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
