package natxsqlite

import "context"

// WithTransactionConnection 业务作用：在已有原同源事务中独占整个同步连接回调，防止SQL间隙被其它入口插入动作。
// 参数说明：
// - ctx：原同源事务预算，不接受独立、普通借用、错源或其它后端的SQL域，不创建BEGIN。
// - action：同步使用本次Connection.Run/CheckReadOnly/Reject，须传播回调context并等待全部SQL、子工作和defer；不得嵌套借用或调用Source.Run。
// 返回：正文、真实工作及来源终态均成立才nil；已有连接回调或SQL时立即Busy并保留rollback-only，不排队；旧Connection与旧context封闭后不影响后续使用者。
func (s *DataSource) WithTransactionConnection(ctx context.Context, action func(context.Context, *Connection) error) error {
	frozen := action
	return s.withConnection(ctx, func(bound context.Context, connection *Connection) error {
		if frozen == nil {
			// 无效正文也是已识别事务的失败，必须先撤销其资格，不能因调用方吞掉声明错误而提交。
			connection.Reject()
			return ErrDataSourceOptions
		}
		return frozen(bound, connection)
	}, true, TransactionRequired, true)
}

// beginConnectionCall 业务作用：按原事务门禁登记普通连接范围或取得整段独占，来源终态退出前不解除凭证。
// 参数说明：
// - call：本次已登记的原嵌套责任，不能使用后来或另一个事务的凭证。
// - exclusive：true要求当前没有其它连接范围或实际SQL，false不能越过已有独占。
// 返回：准入成立为nil；争用在同一短锁内先撤销原域，再由外层观察，不进入宿主、取池或SQL。
func (t *transactionState) beginConnectionCall(call *transactionCall, exclusive bool) error {
	s := t.scope
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		return ErrBorrowClosed
	}
	if s.failure != nil {
		return s.failure
	}
	if _, exists := t.nested[call]; !exists {
		return ErrBorrowClosed
	}
	busy := s.connectionSlot != nil || exclusive && s.operation != nil
	if exclusive && !busy {
		for other := range t.nested {
			if other != call && other.connection {
				busy = true
				break
			}
		}
	}
	if busy {
		// 持有权冲突不能等待本事务自己释放，也不能让被拒参与者的意图在外层吞错后部分提交。
		return s.refuseLocked(ErrBorrowBusy)
	}
	call.connection = true
	if exclusive {
		s.connectionSlot = call
	}
	return nil
}
