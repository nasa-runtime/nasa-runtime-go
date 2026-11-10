package namigrate_pgsql

import (
	"context"
	"database/sql"
	"errors"
	"sync"

	"nasa/natx"
)

var ErrEvidenceScope = errors.New("namigrate-pgsql: migration evidence scope unavailable")
var ErrEvidenceBusy = errors.New("namigrate-pgsql: migration evidence read already active")
var ErrEvidenceInterrupted = errors.New("namigrate-pgsql: migration evidence read interrupted")

type MigrationEvidenceReader interface {
	// Scan 业务作用：在本次完成探针的原会话中同步读取单行证据，不交付延迟SQL责任。
	// 参数说明：
	// - query：受信只读证据SQL，不得包含事务、会话控制或业务写入。
	// - args：本次绑定值，调用期间不得修改。
	// - destinations：本次同步读取目标，不得交给未等待的后台任务。
	// 返回：读取及实际行关闭确认才nil；探针返回后不可继续使用该读者。
	Scan(query string, args []any, destinations ...any) error
	// Query 业务作用：在本次完成探针内有界消费原会话行集，真实Close前保留读责任。
	// 参数说明：
	// - query：受信只读证据SQL。
	// - args：原同步绑定值。
	// - consume：必须同步完成且自行限制材料的行消费闭包。
	// 返回：消费及原行集实际关闭完成才nil；不允许保存Rows或读者后在作用域外继续工作。
	Query(query string, args []any, consume func(*sql.Rows) error) error
}

type evidenceReader struct {
	state *evidenceReaderState
}

type evidenceReaderState struct {
	mu      sync.Mutex
	session *natx.Session
	ctx     context.Context
	open    bool
	active  bool
	done    chan struct{}
	failure error
}

// newEvidenceReader 业务作用：为一轮探针创建可撤销且单读者的原会话视图，不开放Exec或Raw控制能力。
// 参数说明：
// - ctx：本阶段固定取消与期限。
// - session：仍由原Source监督的持锁会话。
// 返回：只在当前Inspect期间开放的读者；不取新连接或启动后台任务。
func newEvidenceReader(ctx context.Context, session *natx.Session) *evidenceReader {
	return &evidenceReader{state: &evidenceReaderState{
		session: session,
		ctx:     ctx,
		open:    true,
		done:    make(chan struct{}),
	}}
}

// begin 业务作用：读SQL前预留本轮单个真实执行位，拒绝迟到读者或并发读者改变完成证据。
// 参数说明: 无。
// 返回：取得执行位才nil；任一拒绝不发SQL，并发拒绝锁存本轮证据失败。
func (r *evidenceReader) begin() (*evidenceReaderState, error) {
	if r == nil || r.state == nil {
		return nil, ErrEvidenceScope
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.open {
		return nil, ErrEvidenceScope
	}
	if s.failure != nil {
		return nil, s.failure
	}
	if err := s.ctx.Err(); err != nil {
		s.failure = err
		return nil, err
	}
	if s.active {
		// 未等待的并发工作不能被完成布尔掩盖，先撤销本轮证据资格再拒绝，无内部排队。
		s.failure = ErrEvidenceBusy
		return nil, ErrEvidenceBusy
	}
	s.active = true
	return s, nil
}

// end 业务作用：真实SQL及其defer退出后归还读执行位，并保留首条失败供探针结果复验。
// 参数说明：
// - cause：原同步读取结果，不格式化或遍历其方法。
// 返回：无返回值；封闭读者时只在最后实际读取退出后发布完成。
func (s *evidenceReaderState) end(cause error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cause != nil && s.failure == nil {
		s.failure = cause
	}
	s.active = false
	if !s.open {
		close(s.done)
	}
}

// seal 业务作用：探针返回或异常时立即撤销新读取，并等待已经受理的SQL及真实Close结束。
// 参数说明: 无。
// 返回：本轮首条读取失败；等待不设置新期限，不因取消提前放弃仍执行的读者。
func (r *evidenceReader) seal() error {
	s := r.state
	s.mu.Lock()
	if s.open {
		s.open = false
		if !s.active {
			close(s.done)
		}
	}
	s.mu.Unlock()
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failure
}

// Scan 业务作用：把单行证据绑定本探针执行位，原会话行关闭及异常责任不交到作用域外。
// 参数说明：
// - query：受信只读证据SQL。
// - args：本次同步绑定值。
// - destinations：证据结果的同步接收目标。
// 返回：原读取及行关闭确认才nil；首错或异常停止本轮证据，不重发SQL。
func (r *evidenceReader) Scan(query string, args []any, destinations ...any) (err error) {
	s, err := r.begin()
	if err != nil {
		return err
	}
	err = ErrEvidenceInterrupted
	defer func() {
		s.end(err)
	}()
	err = s.session.Scan(query, args, destinations...)
	return err
}

// Query 业务作用：把行消费及实际Rows.Close绑定当前探针，任何异常仍保留真实读者责任。
// 参数说明：
// - query：受信只读证据SQL。
// - args：同步绑定值。
// - consume：同步有界消费闭包，不得保存Rows后继续使用。
// 返回：原消费及关闭确认才nil；失败与异常不重发SQL且阻断完成证据。
func (r *evidenceReader) Query(query string, args []any, consume func(*sql.Rows) error) (err error) {
	s, err := r.begin()
	if err != nil {
		return err
	}
	err = ErrEvidenceInterrupted
	defer func() {
		s.end(err)
	}()
	err = s.session.Query(query, args, consume)
	return err
}

// String 业务作用：默认诊断不展开原会话、探针SQL或失败材料。
// 参数说明: 无。
// 返回：固定证据读者摘要。
func (r evidenceReader) String() string {
	return "namigrate_pgsql.MigrationEvidenceReader"
}

// GoString 业务作用：详细格式化同样保护本轮借用及原数据库材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r evidenceReader) GoString() string {
	return r.String()
}
