package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

var ErrStreamRowClosed = errors.New("natx-sqlite: stream row closed")
var ErrStreamRowColumn = errors.New("natx-sqlite: invalid stream row column")

// SQLStreamResult仅在全部逐行交付、原生finalize与最终预算核对成功后交付；不表示外层事务提交。
type SQLStreamResult struct {
	Columns     []string
	Rows        uint64
	CopiedBytes uint64
}

type streamPlan struct {
	idleTimeout time.Duration
	consume     func(context.Context, StreamRow) error
	guard       *Connection
	progress    *streamProgress
}

type streamProgress struct {
	rows uint64
}

// StreamRow只在本行同步消费及其defer内有效，不持有原生内存或授予连接操作权。
type StreamRow struct {
	state *streamRowState
}

type streamRowState struct {
	mu       sync.Mutex
	active   bool
	ctx      context.Context
	deadline time.Time
	columns  []string
	values   []SQLValue
	failure  error
}

// Stream 业务作用：在原借用或环境事务连接上按真实游标逐行消费只读SQL，整个回调及defer结束前不step下一行或归还连接。
// 参数说明：
// - ctx：原回调context及其派生context，继续遵守原总期限和独占许可。
// - statement：原冻结只读计划，不能使用写入或只读资格检查计划。
// - consume：必填同步逐行回调，收到的context保留原SQL域且响应原取消、总期限、本行StreamIdleTimeout及连接停止。
// 返回：完整成功才交付累计行数、逻辑复制字节与元数据；失败前可能已有交付和外部副作用，原事务失败不可吞掉后提交，不自动重放。
func (c *Connection) Stream(ctx context.Context, statement *Statement, consume func(context.Context, StreamRow) error) (*SQLStreamResult, error) {
	return c.StreamObserved(ctx, statement, consume, nil, nil)
}

// StreamObserved 业务作用：在原借用内观察真实游标从prepare到逐行消费及finalize的完整占用，回调等待属于原生窗口责任。
// 参数说明：
// - ctx：原SQL域和固定预算。
// - statement：原冻结只读计划。
// - consume：必填同步逐行消费，行访问首错不得吞掉后继续。
// - observer：可选原固定观察器，公开重赋不改变本次观察域。
// - report：可选本次独占报告，真实返回或异常展开前不得读写或共享。
// 返回：与Stream相同，报告和计数不证明业务副作用回滚或外层事务提交；完整成功时行数来自真实逐行消费，不依赖完整结果缓冲。
func (c *Connection) StreamObserved(ctx context.Context, statement *Statement, consume func(context.Context, StreamRow) error, observer *StatementObserver, report *StatementReport) (*SQLStreamResult, error) {
	plan := prepareStream(statement, consume)
	var state *statementObserverState
	if observer != nil {
		state = observer.state
	}
	result, err := c.runStatement(ctx, plan, report, state)
	return streamResult(result, err, plan)
}

// Stream 业务作用：在原来源同步借用或同源环境事务中逐行消费真实只读游标，不建立逃逸的异步连接或全量行缓冲。
// 参数说明：
// - ctx：原请求取消与环境SQL域，跨后端、错来源或封闭域继续拒绝。
// - statement：原冻结只读计划与累计行数、字节和总期限。
// - consume：必填同步回调，逐行复制后交付；必须等待其全部工作真实退出。
// 返回：完整成功统计或原错误；来源责任覆盖取池、实际游标、回调、defer和日志，超时不提前释放真实资源。
func (s *DataSource) Stream(ctx context.Context, statement *Statement, consume func(context.Context, StreamRow) error) (*SQLStreamResult, error) {
	return s.StreamObserved(ctx, statement, consume, nil, nil)
}

// StreamObserved 业务作用：保持原Source及事务资格，并按同一固定观察域记录同步游标真实占用。
// 参数说明：
// - ctx：原请求与环境事务context。
// - statement：原冻结只读计划。
// - consume：必填同步消费，来源停止不等于回调已结束。
// - observer：可选固定观察器，nil或零值不改变执行政策。
// - report：可选独占单次报告，入口清零；实际prepare之前拒绝不构成尝试。
// 返回：与Stream相同；完整成功行数与复制预算独立于提交事实，失败不返回成功统计但可能已经逐行交付。
func (s *DataSource) StreamObserved(ctx context.Context, statement *Statement, consume func(context.Context, StreamRow) error, observer *StatementObserver, report *StatementReport) (*SQLStreamResult, error) {
	plan := prepareStream(statement, consume)
	var state *statementObserverState
	if observer != nil {
		state = observer.state
	}
	if report != nil {
		*report = StatementReport{}
	}
	var result *SQLResult
	err := s.WithExecution(ctx, TransactionOptional, func(bound context.Context, connection *Connection) (err error) {
		result, err = connection.runStatement(bound, plan, report, state)
		return err
	})
	return streamResult(result, err, plan)
}

// prepareStream 业务作用：在任何宿主调用前固定原语句和同步消费者，流入口不能把写计划或资格检查提升为业务执行。
// 参数说明：
// - statement：已准备的不可变计划，公开句柄重赋不改变其私有内容。
// - consume：本次必填同步逐行回调。
// 返回：只读私有执行模式；非法声明用nil进入原借用门禁，确保活跃事务先保留拒绝。
func prepareStream(statement *Statement, consume func(context.Context, StreamRow) error) *Statement {
	if statement == nil || statement.state == nil || consume == nil || statement.state.options.Write || statement.state.readonlyCheck || statement.state.stream != nil {
		return nil
	}
	plan := *statement.state
	plan.stream = &streamPlan{
		consume:  consume,
		progress: &streamProgress{},
	}
	return &Statement{state: &plan}
}

// streamResult 业务作用：只把原生完整成功并通过上层交付核对的游标统计交给业务，不把部分行当作成功结果。
// 参数说明：
// - result：内部只保存元数据和累计行数的完整候选。
// - err：原借用或Source最终交付错误，不展开宿主材料。
// - plan：本次私有流计划，累计行数只由同步原生消费更新，不改变公开SQLResult结构。
// 返回：失败无成功统计；已发生的逐行交付不能由nil统计推断为未发生。
func streamResult(result *SQLResult, err error, plan *Statement) (*SQLStreamResult, error) {
	if err != nil {
		return nil, err
	}
	return &SQLStreamResult{
		Columns:     result.Columns,
		Rows:        plan.state.stream.progress.rows,
		CopiedBytes: result.MaterializedBytes,
	}, nil
}

// deliver 业务作用：把已复制的当前行封闭在同步消费窗口，访问错误、取消与回调异常不能留下可继续使用的行令牌。
// 参数说明：
// - ctx：私有标准取消context，行锁内不进入宿主方法。
// - deadline：原操作固定绝对期限，本行闲置预算只能取更早截止，不能续期操作。
// - columns：只读原元数据，不向回调交付可改写切片。
// - values：本行独立Go值，已通过累计复制预算。
// 返回：原回调错误优先，否则保留本行取消/超期或访问首错；全部defer真实退出后才封闭本行，不并发finalize或强制结束消费者。
func (s *streamPlan) deliver(ctx context.Context, deadline time.Time, columns []string, values []SQLValue) (err error) {
	// 结果复制完成才开始等待消费，数据库step不占闲置窗口；每行的新窗口不能越过同一操作总截止。
	deadline = minTime(deadline, time.Now().Add(s.idleTimeout))
	consumer, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	row := &streamRowState{
		active:   true,
		ctx:      consumer,
		deadline: deadline,
		columns:  columns,
		values:   values,
	}
	defer func() {
		failure := row.seal()
		if err == nil {
			err = failure
		}
	}()
	if cause := row.check(); cause != nil {
		return cause
	}
	return s.consume(consumer, StreamRow{state: row})
}

// Columns 业务作用：在当前真实逐行消费内读取独立列名，回调不能改写原游标元数据。
// 参数说明: 无。
// 返回：本行仍有效且未取消时交付副本；封闭或已失败行固定拒绝，不取得原生权限。
func (r StreamRow) Columns() ([]string, error) {
	if r.state == nil {
		return nil, ErrStreamRowClosed
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return nil, err
	}
	return append([]string(nil), s.columns...), nil
}

// Value 业务作用：在原行令牌内读取显式类型值，越界与取消首错必须由整个流保留。
// 参数说明：
// - index：当前元数据内的零基列位置。
// 返回：独立值，BLOB每次复制且空BLOB不变为NULL；失败不交付值，旧行不能访问下一行或恢复资格。
func (r StreamRow) Value(index int) (SQLValue, error) {
	if r.state == nil {
		return SQLValue{}, ErrStreamRowClosed
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return SQLValue{}, err
	}
	if index < 0 || index >= len(s.values) {
		s.failure = ErrStreamRowColumn
		return SQLValue{}, s.failure
	}
	value := s.values[index]
	if value.Kind == Blob {
		value.Blob = append([]byte{}, value.Blob...)
	}
	return value, nil
}

// check 业务作用：在行短锁内只查询原私有标准取消状态和固定时刻，不运行任意宿主context或原生操作。
// 参数说明: 无。
// 返回：活跃且无首错才nil；已封闭先拒绝，原期限到期不能因监督竞态降为普通取消。
func (s *streamRowState) check() error {
	if !s.active {
		return ErrStreamRowClosed
	}
	if s.failure != nil {
		return s.failure
	}
	if !time.Now().Before(s.deadline) {
		s.failure = context.DeadlineExceeded
	} else {
		s.failure = s.ctx.Err()
	}
	return s.failure
}

// seal 业务作用：在消费者全部defer退出后永久撤销旧行能力并清除材料引用，吞掉访问错误不能继续下一行。
// 参数说明: 无。
// 返回：当前行首错；不等待或操作原生游标，真实finalize仍由原执行窗口承担。
func (s *streamRowState) seal() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active {
		_ = s.check()
		s.active = false
		s.ctx, s.columns, s.values = nil, nil, nil
	}
	return s.failure
}

// refuse 业务作用：流失败在原生终态日志前撤销原借用或事务资格，诊断不能让失败的消费者继续提交。
// 参数说明: 无。
// 返回：只对本次固定且仍活跃的Connection执行Reject，旧许可封闭时不影响后续持有者。
func (s *streamPlan) refuse() {
	if s != nil && s.guard != nil {
		_ = s.guard.Reject()
	}
}

// streamContext 业务作用：在真实游标窗口内传播原SQL域，并为消费者提供响应原取消、固定期限及连接停止的标准context。
// 参数说明: 无。
// 返回：私有标准context及必须同步调用的收尾；收尾等待唯一有界监督真实退出，不把取消当作消费者已经完成。
func (b statementBudget) streamContext() (context.Context, func()) {
	ctx, cancel := context.WithDeadline(b.ctx, b.deadline)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer forwardBudgetStop(b.deadline, cancel)
		select {
		case <-ctx.Done():
		case <-b.done:
		case <-b.connection.stopped:
		}
	}()
	return ctx, func() {
		cancel()
		<-done
	}
}

// resultRows 业务作用：统一完整缓冲和真实逐行游标的已完成行数，避免以空缓冲伪造零行执行。
// 参数说明：
// - result：仅完整成功的内部结果候选。
// 返回：游标累计行数或普通缓冲长度；nil为零，不从部分交付推断成功。
func (s *streamPlan) resultRows(result *SQLResult) uint64 {
	if result == nil {
		return 0
	}
	if s != nil {
		return s.progress.rows
	}
	return uint64(len(result.Rows))
}

// String 业务作用：默认行格式化不公开列名、载荷或活跃状态材料。
// 参数说明: 无。
// 返回：固定摘要，不访问原行令牌。
func (r StreamRow) String() string {
	return "natx-sqlite.StreamRow"
}

// GoString 业务作用：调试格式保持行材料封闭，不展开内部context或值。
// 参数说明: 无。
// 返回：固定摘要。
func (r StreamRow) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开业务行数据。
// 参数说明: 无。
// 返回：固定摘要值。
func (r StreamRow) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
