package natxsqlite

import (
	"errors"
	"log/slog"
)

var ErrRowSnapshotInvalid = errors.New("natx-sqlite: invalid row snapshot")

// RowSnapshot只保存显式复制的完整Go行，独立于游标、context及Source生命周期，不授予任何执行权限。
type RowSnapshot struct {
	state *rowSnapshotState
}

type rowSnapshotState struct {
	columns []string
	values  []SQLValue
}

// Snapshot 业务作用：在原有效行消费范围内复制完整行数据，允许业务在行令牌封闭及来源关闭后独立读取。
// 参数说明: 无。
// 返回：包含独立列名、显式类型值及BLOB副本的只读快照；封闭、取消、超期或行首错时不交付快照，不延长原执行资格。
func (r StreamRow) Snapshot() (*RowSnapshot, error) {
	if r.state == nil {
		return nil, ErrStreamRowClosed
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := state.check(); err != nil {
		return nil, err
	}
	values := make([]SQLValue, len(state.values))
	for index, value := range state.values {
		if value.Kind == Blob {
			value.Blob = append([]byte{}, value.Blob...)
		}
		values[index] = value
	}
	columns := append([]string(nil), state.columns...)
	// 完整复制耗时仍属于原行消费，已经到期的数据不能因复制开始时有效而取得迟到交付资格。
	if err := state.check(); err != nil {
		return nil, err
	}
	return &RowSnapshot{state: &rowSnapshotState{
		columns: columns,
		values:  values,
	}}, nil
}

// Columns 业务作用：读取已经独立保存的列布局，不再探测旧行context或数据库状态。
// 参数说明: 无。
// 返回：原完整列名的独立切片；零快照拒绝，不保留或恢复任何SQL许可。
func (r *RowSnapshot) Columns() ([]string, error) {
	if r == nil || r.state == nil {
		return nil, ErrRowSnapshotInvalid
	}
	return append([]string(nil), r.state.columns...), nil
}

// Value 业务作用：读取独立行数据并隔离可变BLOB，历史数据读取不能反向改变原流的业务裁决。
// 参数说明：
// - index：原列布局中的零基位置。
// 返回：显式类型值及独立BLOB副本；零快照或越界拒绝，越界只影响本次读取，不改变来源或事务状态。
func (r *RowSnapshot) Value(index int) (SQLValue, error) {
	if r == nil || r.state == nil {
		return SQLValue{}, ErrRowSnapshotInvalid
	}
	state := r.state
	if index < 0 || index >= len(state.values) {
		return SQLValue{}, ErrStreamRowColumn
	}
	value := state.values[index]
	if value.Kind == Blob {
		value.Blob = append([]byte{}, value.Blob...)
	}
	return value, nil
}

// String 业务作用：默认快照展示不隐式展开列名或业务值。
// 参数说明: 无。
// 返回：固定类型摘要，不访问行数据。
func (r RowSnapshot) String() string {
	return "natxsqlite.RowSnapshot"
}

// GoString 业务作用：详细快照展示同样封闭业务材料。
// 参数说明: 无。
// 返回：固定摘要。
func (r RowSnapshot) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不会隐式复制或输出保存的完整行。
// 参数说明: 无。
// 返回：固定摘要值。
func (r RowSnapshot) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
