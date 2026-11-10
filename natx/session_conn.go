package natx

import (
	"database/sql"
	"database/sql/driver"
	"errors"
)

// Exec 业务作用：在原独占连接和固定总期限内同步执行一条无结果集SQL，首错后停止本作用域新SQL。
// 参数说明：
// - query：宿主准备的参数化SQL，库不解析或重写事务、锁及权限语义。
// - args：参数值，调用期间不得并发修改引用内容。
// 返回：驱动确认的Result；错误默认脱敏且保留原证据，不自动重试、不推断显式COMMIT结果。
func (s *Session) Exec(query string, args ...any) (result sql.Result, err error) {
	state, err := s.begin()
	if err != nil {
		return nil, err
	}
	err = ErrSessionInterrupted
	defer func() {
		state.end(err)
	}()
	var cause error
	result, cause = state.conn.ExecContext(state.ctx, query, args...)
	if cause != nil {
		return nil, &sessionFailure{cause: cause}
	}
	return result, nil
}

// Scan 业务作用：在原独占连接内完成单行读取及实际行关闭，不把延迟Scan责任交付到作用域外。
// 参数说明：
// - query：参数化单行查询。
// - args：本次绑定参数。
// - destinations：当前同步调用内接收列值的目标。
// 返回：单行扫描及关闭均成功时nil；缺失、解码或驱动错误保留且停止后续SQL，不更换连接。
func (s *Session) Scan(query string, args []any, destinations ...any) (err error) {
	state, err := s.begin()
	if err != nil {
		return err
	}
	err = ErrSessionInterrupted
	defer func() {
		state.end(err)
	}()
	if cause := state.conn.QueryRowContext(state.ctx, query, args...).Scan(destinations...); cause != nil {
		return &sessionFailure{cause: cause}
	}
	return nil
}

// Query 业务作用：在有限同步消费闭包内读取原会话结果，并在归还执行位前强制关闭结果流。
// 参数说明：
// - query：参数化查询。
// - args：本次绑定参数。
// - consume：同步消费Rows的闭包，不得把Rows或依赖其借用的工作交给未等待的后台任务。
// 返回：读取、消费及实际Close均成功时nil；首错保留并停止后续SQL，异常退出仍先执行关闭责任。
func (s *Session) Query(query string, args []any, consume func(*sql.Rows) error) (err error) {
	state, err := s.begin()
	if err != nil {
		return err
	}
	err = ErrSessionInterrupted
	defer func() {
		state.end(err)
	}()
	if consume == nil {
		return &sessionFailure{cause: ErrInvalidCall}
	}
	rows, cause := state.conn.QueryContext(state.ctx, query, args...)
	if cause != nil {
		return &sessionFailure{cause: cause}
	}
	defer func() {
		// 首次结果流关闭的失败不能因之后重复Close返回nil而丢失，实际关闭退出前保留执行位。
		previous := err
		// Close的异常即使被上层恢复，也必须停止本会话后续SQL，不能沿用尚未关闭结果流时的nil。
		err = ErrSessionInterrupted
		closeErr := rows.Close()
		err = previous
		if closeErr != nil {
			err = &sessionFailure{cause: errors.Join(previous, closeErr)}
		}
	}()
	if cause := consume(rows); cause != nil {
		return &sessionFailure{cause: cause}
	}
	if cause := rows.Err(); cause != nil {
		return &sessionFailure{cause: cause}
	}
	return nil
}

// disposeSession 业务作用：先记录真实驱动首次Close，再以ErrBadConn将物理会话永久移出池，等待标准库退役结束。
// 参数说明：
// - conn：本作用域独占连接，可为nil表示尚未取得物理借用。
// - cleanup：首次借用时冻结的原SDK清理通道，其它同步驱动为nil。
// 返回：首次Close及异常证据；标准库再次关闭的nil不抹除首错，panic/Goexit被保护且不冒充关闭确认。
func disposeSession(conn *sql.Conn, cleanup <-chan struct{}) error {
	if conn == nil {
		return nil
	}
	// SDK可能在Close返回前只发布逻辑closed；即使驱动异常退出也先等待原底层收尾，再发布完成。
	defer waitDriverCleanup(cleanup)
	var first, abnormal, rawErr error
	done := make(chan struct{})
	go func() {
		normal := false
		defer close(done)
		defer func() {
			if recover() != nil {
				abnormal = ErrSessionClosePanic
			} else if !normal {
				abnormal = ErrSessionCloseExit
			}
		}()
		called := false
		rawErr = conn.Raw(func(value any) error {
			called = true
			physical, ok := value.(driver.Conn)
			if !ok {
				first = ErrSessionCleanup
				return driver.ErrBadConn
			}
			// sql.Conn.Raw的坏连接退役会忽略驱动Close错误；先保留首次证据，再让标准库完成池内退役。
			first = physical.Close()
			return driver.ErrBadConn
		})
		if !called || rawErr != driver.ErrBadConn {
			// SQL阶段已把连接标坏等情形不再能复验首次Close，不能凭ErrConnDone宣称会话锁已解除。
			rawErr = errors.Join(ErrSessionCleanup, rawErr)
		} else {
			rawErr = nil
		}
		normal = true
	}()
	// 清理没有新期限，观察者离开也不能释放仍在Close、标准库退役或其defer中的真实责任。
	<-done
	return errors.Join(first, abnormal, rawErr)
}
