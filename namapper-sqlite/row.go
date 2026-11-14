package namappersqlite

import (
	"context"
	"errors"
	"sync"

	sqlite "nasa/natx-sqlite"
)

var ErrRowClosed = errors.New("namapper-sqlite: row decoding scope ended")
var ErrRowColumn = errors.New("namapper-sqlite: row column outside result")
var ErrRowNotRead = errors.New("namapper-sqlite: decoder did not read row values")

type Row interface {
	// Columns 业务作用：读取本行固定列名，不授予结果游标或原生连接控制权。
	// 参数说明: 无。
	// 返回：独立列名切片；封闭后拒绝，不改变原列名。
	Columns() ([]string, error)
	// Value 业务作用：显式读取已完整复制到Go的带类型列值，不执行隐式宿主Scanner或类型转换。
	// 参数说明：
	// - index：零基列序号，重复列名仍可按明确位置读取。
	// 返回：独立SQLValue，BLOB重新复制；活动域越界或过期保留首错，封闭后固定Closed。
	Value(index int) (sqlite.SQLValue, error)
}

type rowReader struct {
	state *rowState
}

type rowState struct {
	mu      sync.Mutex
	ctx     context.Context
	columns []string
	values  []sqlite.SQLValue
	cursor  *sqlite.StreamRow
	active  bool
	used    bool
	cause   error
}

// Columns 业务作用：只交付本行独立元数据，封闭后不暴露旧结果或下一行材料。
// 参数说明: 无。
// 返回：列名副本或Closed，不执行宿主回调。
func (r *rowReader) Columns() ([]string, error) {
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return nil, ErrRowClosed
	}
	return append([]string(nil), s.columns...), nil
}

// Value 业务作用：在行令牌与固定取消树下读取缓冲或当前游标的显式列，越界或期限失败不能被解码器吞掉后交付成功。
// 参数说明：
// - index：本行零基列位置，不按不可信名称猜测或转换值类型。
// 返回：整数、有限实数、UTF8文本、NULL或独立BLOB；失败返回零值，原行首错保留。
func (r *rowReader) Value(index int) (sqlite.SQLValue, error) {
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return sqlite.SQLValue{}, ErrRowClosed
	}
	if s.cursor != nil {
		if s.cause != nil {
			return sqlite.SQLValue{}, s.cause
		}
		// 当前游标令牌自行核对固定期限和标准取消，不能先用派生context的普通取消覆盖已经到期的原生行责任。
		value, err := s.cursor.Value(index)
		if err == sqlite.ErrStreamRowColumn {
			err = ErrRowColumn
		}
		s.cause = err
		s.used = err == nil
		return value, err
	}
	if s.cause == nil {
		// ctx由当前执行域派生的标准cancelCtx固定，不在行锁内调用任意宿主context实现。
		s.cause = s.ctx.Err()
	}
	if s.cause == nil && (index < 0 || index >= len(s.values)) {
		s.cause = ErrRowColumn
	}
	if s.cause != nil {
		return sqlite.SQLValue{}, s.cause
	}
	s.used = true
	value := s.values[index]
	if value.Blob != nil {
		value.Blob = append([]byte{}, value.Blob...)
	}
	return value, nil
}

// seal 业务作用：永久封闭当前行并核对首错，解码器没有读取实际列不能把常量当成有效映射结果。
// 参数说明：
// - requireRead：只有正常成功解码才要求读取列，异常或明确失败不追加未读原因。
// 返回：原首错或未读拒绝；清除原材料，旧行不能再读取或影响后来行。
func (s *rowState) seal(requireRead bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active = false
	if s.cause == nil && requireRead && !s.used {
		s.cause = ErrRowNotRead
	}
	s.columns, s.values, s.ctx = nil, nil, nil
	s.cursor = nil
	return s.cause
}

// decodeRow 业务作用：同步映射完整Go行，任何宿主异常或已吞行错误都先封闭令牌，不留下可读旧结果。
// 参数说明：
// - ctx：本次执行域内派生的标准取消context，调用者负责在完整执行后取消。
// - columns：原完整结果列名，映射期间只读。
// - values：本行已复制的SQLite值，不含原生内存引用。
// - decode：同步业务类型映射函数，输出对象及闭包内存由业务负责。
// 返回：完整业务值或原错误，失败不交付部分值；panic与Goexit沿原栈退出并封闭本行。
func decodeRow[T any](ctx context.Context, columns []string, values []sqlite.SQLValue, decode func(context.Context, Row) (T, error)) (value T, err error) {
	state := &rowState{
		ctx:     ctx,
		columns: columns,
		values:  values,
		active:  true,
	}
	return decodePreparedRow(ctx, state, decode)
}

// decodePreparedRow 业务作用：在已固定的完整行或当前游标行内同步映射，统一封闭令牌并保留解码及访问首错。
// 参数说明：
// - ctx：本次真实执行内的私有标准取消context，不在行锁内调用宿主。
// - state：本行独立令牌，缓冲值或当前只读游标互斥提供材料。
// - decode：原固定同步业务映射，不取得下一行或连接权限。
// 返回：完整业务值或原错误；正常成功必须读取至少一列，任何异常沿原栈退出并先封闭行。
func decodePreparedRow[T any](ctx context.Context, state *rowState, decode func(context.Context, Row) (T, error)) (value T, err error) {
	returned := false
	defer func() {
		if cause := state.seal(returned && err == nil); cause != nil {
			if err == nil {
				err = cause
			} else if err != cause {
				err = errors.Join(err, cause)
			}
		}
	}()
	value, err = decode(ctx, &rowReader{state: state})
	returned = true
	return value, err
}
