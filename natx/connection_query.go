package natx

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"
)

// Query 业务作用：在原普通连接上完成真实prepared绑定和受控结果消费，不让Rows、Stmt或延迟Scan逃出借用责任。
// 参数说明：
// - ctx：原WithConnection交付context或其子context，不刷新预算。
// - query：受信单条参数化SQL，最多MaxConnectionQueryBytes；不检查其只读性或撤销自动提交副作用。
// - args：最多MaxConnectionArguments个位置参数，只复制外层列表，宿主Valuer在标准库执行借用锁之前同步求值。
// - consume：同步消费受控Rows的闭包，须等待全部派生消费，不得留下外部会话或事务控制状态。
// 返回：Prepare、参数回调、读取、消费和实际Rows/Stmt关闭均确认时nil；失败保留并停止本作用域后续SQL，不自动重试。
func (c *Connection) Query(ctx context.Context, query string, args []any, consume func(*Rows) error) (err error) {
	if c == nil || c.state == nil {
		return ErrConnectionClosed
	}
	state := c.state
	admitted := false
	err = ErrConnectionInterrupted
	defer func() {
		defer func() {
			if admitted {
				state.end(err)
			} else if err != nil {
				state.refuse(err)
			}
		}()
		// 取消级别依据原context事实，不能为日志调用宿主错误的任意Is或Unwrap方法。
		previous := err
		err = ErrConnectionInterrupted
		cancelled := ctx != nil && ctx.Err() != nil
		err = previous
		if cancelled {
			state.mu.Lock()
			state.cancelled = true
			state.mu.Unlock()
		}
	}()
	if cause := state.begin(ctx); cause != nil {
		return cause
	}
	admitted = true
	if consume == nil || len(query) == 0 || len(query) > MaxConnectionQueryBytes || !utf8.ValidString(query) || strings.IndexByte(query, 0) >= 0 || len(args) > MaxConnectionArguments {
		return connectionFailure{cause: ErrInvalidCall}
	}
	frozen := append([]any(nil), args...)
	statement, cause := state.conn.PrepareContext(ctx, query)
	if cause != nil {
		return connectionFailure{cause: cause}
	}
	defer func() {
		previous := err
		err = ErrConnectionInterrupted
		closeErr := statement.Close()
		err = previous
		if closeErr != nil {
			state.mu.Lock()
			state.hardFailure = true
			state.mu.Unlock()
			err = connectionFailure{cause: errors.Join(previous, ErrConnectionQueryClose, closeErr)}
		}
	}()
	// 参数回调不在标准库的事务或连接借用锁内运行，异常仍可进入原关闭流程。
	if cause := resolveConnectionArguments(frozen); cause != nil {
		return connectionFailure{cause: errors.Join(ErrConnectionArguments, cause)}
	}
	rows, cause := statement.QueryContext(ctx, frozen...)
	if cause != nil {
		return connectionFailure{cause: cause}
	}
	var stream *Rows
	var streamState *connectionRowsState
	defer func() {
		previous := err
		err = ErrConnectionInterrupted
		var scanErr error
		if streamState != nil {
			scanErr = streamState.seal()
			if scanErr == ErrConnectionInterrupted {
				state.mu.Lock()
				state.interrupted = true
				state.mu.Unlock()
			}
		}
		closeErr := rows.Close()
		err = previous
		if scanErr != nil || closeErr != nil {
			if closeErr != nil {
				state.mu.Lock()
				state.hardFailure = true
				state.mu.Unlock()
			}
			if closeErr != nil {
				closeErr = errors.Join(ErrConnectionQueryClose, closeErr)
			}
			err = connectionFailure{cause: errors.Join(previous, scanErr, closeErr)}
		}
	}()
	columns, cause := rows.Columns()
	if cause != nil {
		return connectionFailure{cause: cause}
	}
	if len(columns) > MaxConnectionColumns {
		return connectionFailure{cause: ErrConnectionColumns}
	}
	streamState = &connectionRowsState{
		rows:    rows,
		columns: columns,
		active:  true,
	}
	stream = &Rows{state: streamState}
	if cause := consume(stream); cause != nil {
		return connectionFailure{cause: cause}
	}
	if cause := rows.Err(); cause != nil {
		return connectionFailure{cause: cause}
	}
	return nil
}
