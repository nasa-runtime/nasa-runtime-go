package namappersqlite

import (
	"context"
	"errors"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

// Stream 业务作用：在原只读查询及Source责任内按真实SQLite游标逐行映射并同步消费T，不积累完整原生或业务行集合。
// 参数说明：
// - ctx：原请求及方法auto/mandatory/never资格，固定总期限覆盖构造、游标、映射、消费及同步收尾。
// - args：原静态绑定或动态Build的稳定显式业务输入组，不能经宿主隐式转换。
// - consume：必填同步消费者，Decode的Row已封闭后才交付独立T；须响应context并等待全部工作实际退出。
// 返回：全部行、真实finalize与最终资格核对成功才nil；失败前可能已经交付及产生外部副作用，写返回拒绝，吞错不能提交原事务，不自动重放。
func (q *Query[T]) Stream(ctx context.Context, args []sqlite.SQLValue, consume func(context.Context, T) error) error {
	_, err := q.run(ctx, args, queryDelivery[T]{
		each:    true,
		stream:  true,
		consume: consume,
	})
	return err
}

// streamRows 业务作用：把原只读语句接入真实逐行游标，在每行原生责任内完成列合同、封闭映射及同步业务消费。
// 参数说明：
// - ctx：原Source内固定的私有标准预算，不按行续期。
// - connection：原借用或同源环境事务连接，不转授给消费者。
// - statement：已冻结的静态或动态只读SQL及同组实际参数。
// - consume：原固定同步业务消费者，非nil已由原执行门禁核对。
// - observation：可选原stream方法的独立消费观察，nil保留query方法原游标合同。
// - stage：本次固定失败阶段；真实下一step前恢复Statement，不能把后续SQL错误归到先前成功映射。
// - mapped：已正常完成消费的业务行数，不证明随后游标或外层事务成功。
// - report：原单次原生窗口报告，消费等待属于真实尚未finalize的占用。
// 返回：完整游标及全部消费成立才nil；原生或业务失败先由原连接保护，保留实际阶段及错误，不返回部分T或执行重放。
func (s *queryState[T]) streamRows(ctx context.Context, connection *sqlite.Connection, statement *sqlite.Statement, consume func(context.Context, T) error, observation *core.MapperStreamScope, stage *FailureStage, mapped *int, report *sqlite.StatementReport) error {
	result, err := connection.StreamObserved(ctx, statement, func(bound context.Context, row sqlite.StreamRow) error {
		*stage = StageMapping
		if err := queryContextFailure(bound); err != nil {
			return err
		}
		columns, err := row.Columns()
		if err != nil {
			return err
		}
		if s.policy.columns != 0 && len(columns) != s.policy.columns {
			return ErrScalarColumn
		}
		value, err := decodePreparedRow(bound, &rowState{
			ctx:     bound,
			columns: columns,
			cursor:  &row,
			active:  true,
		}, s.decode)
		if err != nil {
			if err == ErrNotFound {
				*stage = StageNotFound
			}
			return err
		}
		*stage = StageConsumer
		// 行令牌已封闭，仍须在下一业务副作用前复验原固定期限；解码成功不能续期消费权限。
		if err := queryContextFailure(bound); err != nil {
			return err
		}
		var consumed error
		if observation == nil {
			consumed = consume(bound, value)
		} else {
			consumed = observation.Deliver(func() error {
				return consume(bound, value)
			})
		}
		if consumed != nil {
			return consumed
		}
		*mapped++
		*stage = StageStatement
		return nil
	}, &s.native, report)
	if err != nil {
		if s.policy.stream && s.policy.columns != 0 && report != nil && report.ColumnsRejected {
			// 只按原生已确认门禁解释单列拒绝，空流也不能因没有行回调而漏检；原来源原因继续显式保留。
			*stage = StageMapping
			return errors.Join(ErrScalarColumn, err)
		}
		if *stage != StageStatement {
			if execution, ok := err.(*sqlite.ExecutionError); ok {
				// 只拆开原Native包的固定执行壳，恢复同步业务首错；不遍历宿主错误推断SQL阶段或取消。
				return execution.Unwrap()
			}
		}
		return err
	}
	*stage = StageMapping
	// 空流仍须核对真实prepare元数据，不能因没有Decode而把多列空结果交付给标量声明。
	if s.policy.columns != 0 && len(result.Columns) != s.policy.columns {
		return ErrScalarColumn
	}
	return nil
}
