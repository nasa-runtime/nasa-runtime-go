package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

type JournalMode string
type Synchronous string

const (
	JournalWAL           JournalMode = "wal"
	JournalDelete        JournalMode = "delete"
	SyncNormal           Synchronous = "normal"
	SyncFull             Synchronous = "full"
	SyncExtra            Synchronous = "extra"
	MaxNativeConnections             = 64
)

var ErrConnectionOptions = errors.New("natx-sqlite: invalid native connection policy")
var ErrConnectionOpen = errors.New("natx-sqlite: native connection preparation failed")
var ErrConnectionPolicy = errors.New("natx-sqlite: actual native policy rejected")
var ErrConnectionClosed = errors.New("natx-sqlite: native connection admission closed")
var ErrConnectionClose = errors.New("natx-sqlite: native connection close unconfirmed")
var ErrConnectionUnsupported = errors.New("natx-sqlite: native connection requires Linux or macOS")

var connectionSequence atomic.Uint64
var connectionFaults [3]nalog.EventGate

const MaxWALAutoCheckpointPages uint32 = 1<<31 - 1
const defaultWALAutoCheckpointPages uint32 = 1000

type ConnectionOptions struct {
	JournalMode JournalMode
	Synchronous Synchronous
	BusyTimeout time.Duration
	OpenTimeout time.Duration
	// WALAutoCheckpointPages为零表示可写WAL采用1000页；显式正数只允许可写WAL，不表示停用checkpoint。
	WALAutoCheckpointPages uint32
}

// ConnectionCapabilities 保存这一物理连接实际确认的策略，不是可转交给另一数据库的权限。
type ConnectionCapabilities struct {
	EngineVersion          string
	EngineNumber           int
	JournalMode            JournalMode
	Synchronous            Synchronous
	ReadOnly               bool
	ForeignKeys            bool
	TrustedSchema          bool
	ReadUncommitted        bool
	FullFSync              bool
	CheckpointFullFSync    bool
	JSON                   bool
	Returning              bool
	MaxBindings            int
	BusyTimeout            time.Duration
	Authorizer             bool
	Defensive              bool
	SQLByteLimit           int
	ValueByteLimit         int
	WALAutoCheckpointPages uint32
}

type ConnectionOwner struct {
	state *connectionState
}

type connectionState struct {
	mu           sync.Mutex
	id           uint64
	file         *fileState
	reference    *fileReference
	backend      connectionBackend
	capabilities ConnectionCapabilities
	stopping     bool
	closing      bool
	closed       bool
	finished     bool
	preparing    bool
	active       int
	operation    chan struct{}
	stopped      chan struct{}
	closeErr     error
	done         chan struct{}
}

type connectionBackend interface {
	// open 业务作用：取得并完整确认原生能力，失败保留部分句柄供真实收尾。
	// 参数说明：
	// - budget：原调用固定预算。
	// 返回：完整能力或固定错误，不交付裸句柄。
	open(connectionBudget) (ConnectionCapabilities, error)
	// close 业务作用：执行真实原生析构，不把观察取消当作实际完成。
	// 参数说明: 无。
	// 返回：析构确认才nil，失败保持原文件引用。
	close() error
}

type connectionBudget struct {
	ctx      context.Context
	deadline time.Time
	file     *fileState
}

type ConnectionSnapshot struct {
	OwnerID          uint64
	FileOwnerID      uint64
	Stopping         bool
	Closing          bool
	Closed           bool
	CloseFailed      bool
	ActiveOperations int
}

// DefaultConnectionOptions 业务作用：为原私有文件选择固定WAL持久策略及完整打开预算，不从待打开文件降低安全默认值。
// 参数说明: 无。
// 返回：WAL/FULL、1秒busy及3秒打开预算，可写WAL自动checkpoint缺省1000页，尚不取得原生连接或文件权威。
func DefaultConnectionOptions() ConnectionOptions {
	return ConnectionOptions{
		JournalMode: JournalWAL,
		Synchronous: SyncFull,
		BusyTimeout: time.Second,
		OpenTimeout: 3 * time.Second,
	}
}

// Validate 业务作用：在原生打开前限定SQLite持久策略和等待工作，禁止关闭同步或隐式未知模式。
// 参数说明: 无。
// 返回：WAL/DELETE与NORMAL/FULL/EXTRA、正整毫秒且不超过60秒的预算成立时nil；显式自动checkpoint只允许WAL且不超过i32最大值，只读事实由原文件门禁继续核对，不执行IO。
func (o ConnectionOptions) Validate() error {
	if o.JournalMode != JournalWAL && o.JournalMode != JournalDelete {
		return ErrConnectionOptions
	}
	if o.Synchronous != SyncNormal && o.Synchronous != SyncFull && o.Synchronous != SyncExtra {
		return ErrConnectionOptions
	}
	if o.WALAutoCheckpointPages > MaxWALAutoCheckpointPages || o.WALAutoCheckpointPages != 0 && o.JournalMode != JournalWAL {
		return ErrConnectionOptions
	}
	for _, duration := range []time.Duration{o.BusyTimeout, o.OpenTimeout} {
		if duration <= 0 || duration > time.Minute || duration%time.Millisecond != 0 {
			return ErrConnectionOptions
		}
	}
	return nil
}

// OpenConnection 业务作用：在原文件权威下同步取得受检原生连接，准备与失败清理都持续保活原文件引用。
// 参数说明：
// - ctx：原取消和期限，不能延长本次OpenTimeout，观察取消不替代真实原生返回。
// - file：原已取得的私有文件owner，公开句柄重赋不能换成本次另一文件。
// - options：全部显式有效的固定引擎策略，同一文件owner首次固定后不可更换。
// 返回：真实引擎、JSON/RETURNING、文件身份与所有策略回读成立才交付owner；失败无部分连接或裸driver权力。
func OpenConnection(ctx context.Context, file *FileOwner, options ConnectionOptions) (owner *ConnectionOwner, err error) {
	var state *connectionState
	var callReference *fileReference
	delivered := false
	defer func() {
		defer func() {
			if state != nil {
				state.finishPreparation()
			}
			if callReference != nil {
				callReference.release()
			}
		}()
		if !delivered && state != nil {
			// 原生或日志异常也沿唯一实际关闭责任收尾，不随调用方取消提前归还文件权威。
			state.stop()
		}
		if err != nil || !delivered {
			level, reason := slog.LevelError, "preparation_failed"
			if err == context.Canceled {
				level, reason = slog.LevelDebug, "canceled"
			} else if err == context.DeadlineExceeded || err == ErrFileClosed || err == ErrFileCapacity || err == ErrBorrowScope || err == ErrBorrowClosed {
				level, reason = slog.LevelWarn, "admission_rejected"
			}
			if decision := connectionFaults[0].Failure(); decision.Emit {
				fileLogger.Log(context.Background(), level, "SQLite native connection rejected", "operation", "connection_open", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if file == nil || file.state == nil || ctx == nil {
		return nil, ErrConnectionOptions
	}
	original := file.state
	// 打开新原生连接属于独立资源动作，不能借已有SQL域的context绕过其执行或提交边界。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		return nil, cause
	}
	if marked := borrowFromContext(ctx); marked != nil {
		return nil, marked.refuse(ErrBorrowScope)
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	// 显式自动checkpoint属于写提交策略，只读文件不能借连接初始化取得这项权力。
	if original.readOnly && options.WALAutoCheckpointPages != 0 {
		return nil, ErrConnectionOptions
	}
	if !original.readOnly && options.JournalMode == JournalWAL && options.WALAutoCheckpointPages == 0 {
		// 缺省与显式1000页先规范为同一固定策略，再参与同文件比较，不能把等价声明当成不同连接政策。
		options.WALAutoCheckpointPages = defaultWALAutoCheckpointPages
	}
	if !nativeConnectionSupported() {
		return nil, ErrConnectionUnsupported
	}
	deadline := time.Now().Add(options.OpenTimeout)
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	budget := connectionBudget{
		ctx:      ctx,
		deadline: deadline,
		file:     original,
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	reference, callReference, err := original.retainNative()
	if err != nil {
		return nil, err
	}
	id, err := nextConnectionID()
	if err != nil {
		reference.release()
		return nil, err
	}
	state = &connectionState{
		id:        id,
		file:      original,
		reference: reference,
		done:      make(chan struct{}),
		operation: make(chan struct{}, 1),
		stopped:   make(chan struct{}),
		preparing: true,
	}
	if err := original.anchorNative(state); err != nil {
		return nil, err
	}
	if original.publication != nil {
		// 候选必须保留打开阶段的原owner；失败交付返回nil也不能丢失真实C关闭及其历史证据。
		original.publication.target = &ConnectionOwner{state: state}
	}
	if original.restoration != nil {
		// 恢复源的打开失败同样必须保留原owner，后续清理不能因未交付而遗漏真实C责任。
		original.restoration.source = &ConnectionOwner{state: state}
	}
	timer := time.NewTimer(max(0, time.Until(deadline)))
	defer timer.Stop()
	select {
	case original.nativeInit <- struct{}{}:
		defer func() {
			<-original.nativeInit
		}()
	case <-ctx.Done():
		return nil, context.Canceled
	case <-timer.C:
		return nil, context.DeadlineExceeded
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	if original.nativePolicy == nil {
		policy := options
		original.nativePolicy = &policy
	} else if *original.nativePolicy != options {
		return nil, ErrConnectionPolicy
	}
	state.backend = newConnectionBackend(original, options)
	capabilities, err := state.backend.open(budget)
	if err != nil {
		return nil, err
	}
	if original.nativeCapabilities != nil && *original.nativeCapabilities != capabilities {
		return nil, ErrConnectionPolicy
	}
	if original.nativeCapabilities == nil {
		copy := capabilities
		original.nativeCapabilities = &copy
	}
	state.capabilities = capabilities
	if err := budget.check(); err != nil {
		return nil, err
	}
	fileLogger.Info("SQLite native connection prepared", "operation", "connection_prepared", "owner_id", original.id, "connection_id", state.id, "engine_number", capabilities.EngineNumber)
	if decision := connectionFaults[0].Recovery(); decision.Emit {
		fileLogger.Info("SQLite native connection preparation recovered", "operation", "connection_open_recovered", "owner_id", original.id, "connection_id", state.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	// 准备日志可能延后实际交付，必须再次核对原期限与原文件停止，不能把迟到连接当成新准入。
	if err := original.verifyIdentity(); err != nil {
		return nil, err
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	owner = &ConnectionOwner{state: state}
	delivered = true
	return owner, nil
}

// nextConnectionID 业务作用：为实际连接责任分配单调进程身份，耗尽时拒绝而不是与历史连接重号。
// 参数说明: 无。
// 返回：唯一正编号；uint64耗尽固定容量拒绝，不执行IO或取得文件权限。
func nextConnectionID() (uint64, error) {
	for {
		previous := connectionSequence.Load()
		if previous == ^uint64(0) {
			return 0, ErrFileCapacity
		}
		if connectionSequence.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}

// retainNative 业务作用：在原生打开之前占实际容量及文件引用，覆盖尚未取得原生句柄的初始化失败路径。
// 参数说明: 无。
// 返回：独立原生引用及本次调用栈引用；停止或64个实际连接责任满额拒绝，两个凭证各在对应真实责任退出后归还。
func (s *fileState) retainNative() (*fileReference, *fileReference, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || s.fault != nil {
		return nil, nil, ErrFileClosed
	}
	if s.references > maxFileReferences-2 || s.nativeLive >= s.nativeLimit {
		return nil, nil, ErrFileCapacity
	}
	s.references += 2
	s.nativeLive++
	return &fileReference{
		state:  s,
		native: true,
	}, &fileReference{state: s}, nil
}

// anchorNative 业务作用：把真实原生责任挂到原文件锚点，句柄被遗失或析构未确认时仍保活SQLite上下文及文件锁。
// 参数说明：
// - owner：本次已经占用原生引用但尚未进入原生打开的独立关闭状态。
// 返回：原文件仍可接纳且容量成立才nil；停止或重复身份拒绝，不执行原生或日志IO。
func (s *fileState) anchorNative(owner *connectionState) error {
	s.mu.Lock()
	// 文件停止不能借已经取得的引用重新开放原生准入，失败仍由调用栈交接真实关闭责任。
	if s.stopping || s.fault != nil {
		s.mu.Unlock()
		return ErrFileClosed
	}
	if len(s.nativeOwners) >= MaxNativeConnections || s.nativeOwners[owner.id] != nil {
		s.mu.Unlock()
		return ErrFileCapacity
	}
	owner.reference.connectionID = owner.id
	s.nativeOwners[owner.id] = owner
	pool := s.pool
	s.mu.Unlock()
	if pool != nil {
		return pool.recordNative(owner)
	}
	return nil
}

// finishPreparation 业务作用：让来源可提前撤销部分打开的连接，但只在真实工厂及其日志退出后启动原生析构。
// 参数说明: 无。
// 返回：准备责任结束；若已停止且无活动SQL才交接唯一关闭，不与尚在初始化的句柄并发Close。
func (s *connectionState) finishPreparation() {
	s.mu.Lock()
	s.preparing = false
	if s.stopping && !s.closing && !s.finished && s.active == 0 {
		s.closing = true
		go s.close()
	}
	s.mu.Unlock()
}

// check 业务作用：在原生准备步骤及最终交付边界复验原取消、固定期限与文件权威，不执行外部错误链。
// 参数说明: 无。
// 返回：原预算及文件准入仍有效时nil；任意context错误收敛到固定取消或期限，停止后不开放新物理连接。
func (b connectionBudget) check() error {
	if err := b.ctx.Err(); err != nil {
		if err == context.DeadlineExceeded {
			return context.DeadlineExceeded
		}
		return context.Canceled
	}
	if !time.Now().Before(b.deadline) {
		return context.DeadlineExceeded
	}
	b.file.mu.Lock()
	stopped := b.file.stopping || b.file.fault != nil
	b.file.mu.Unlock()
	if stopped {
		return ErrFileClosed
	}
	return nil
}

// Capabilities 业务作用：读取这一原生连接实际确认的引擎与策略事实，不在抓取或展示时执行SQL。
// 参数说明: 无。
// 返回：独立固定能力；零值拒绝，关闭后仍为历史事实，不授予执行或重绑定权限。
func (o *ConnectionOwner) Capabilities() (ConnectionCapabilities, error) {
	if o == nil || o.state == nil {
		return ConnectionCapabilities{}, ErrConnectionClosed
	}
	return o.state.capabilities, nil
}

// StopAdmission 业务作用：无IO撤销原连接新业务准入并登记唯一实际关闭责任，不关闭原文件owner的其它连接。
// 参数说明: 无。
// 返回：短内存动作完成，实际原生关闭及文件引用归还继续由本连接责任持有。
func (o *ConnectionOwner) StopAdmission() {
	if o != nil && o.state != nil {
		o.state.stop()
	}
}

// stop 业务作用：线性化连接停止与唯一收尾，避免多次关闭并发进入同一SQLite原生析构。
// 参数说明: 无。
// 返回：停止先登记，初始化或SQL真实退出后启动唯一收尾；不持锁执行原生或日志。
func (s *connectionState) stop() {
	s.mu.Lock()
	if !s.stopping {
		s.stopping = true
		close(s.stopped)
	}
	if !s.preparing && !s.closing && !s.finished && s.active == 0 {
		s.closing = true
		go s.close()
	}
	s.mu.Unlock()
}

// close 业务作用：真实原生关闭及终态日志结束后归还原文件引用，未确认析构时继续保留容量和锁。
// 参数说明: 无。
// 返回：关闭结果写入原状态并完成唯一通知；日志异常不遗漏原生清理，失败不释放未确认引用。
func (s *connectionState) close() {
	defer func() {
		s.mu.Lock()
		s.closing, s.finished = false, true
		s.mu.Unlock()
		close(s.done)
	}()
	stopObserved, terminalObserved := false, false
	defer func() {
		_ = recover()
		if !stopObserved || !terminalObserved {
			s.mu.Lock()
			if s.closeErr == nil {
				s.closeErr = ErrFileObservation
			}
			s.mu.Unlock()
			if decision := connectionFaults[2].Failure(); decision.Emit {
				_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "connection_close", "observation_failed", slog.Uint64("connection_id", s.id), slog.Uint64("suppressed", decision.Suppressed))
			}
		}
	}()
	defer func() {
		var err error
		if s.backend != nil {
			err = s.backend.close()
		}
		s.mu.Lock()
		s.closeErr, s.closed = err, err == nil
		s.mu.Unlock()
		if err != nil {
			if decision := connectionFaults[2].Failure(); decision.Emit {
				_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "connection_close", "native_close_unconfirmed", slog.Uint64("connection_id", s.id), slog.Uint64("suppressed", decision.Suppressed))
			}
			terminalObserved = true
			return
		}
		defer s.reference.release()
		fileLogger.Info("SQLite native connection closed", "operation", "connection_closed", "owner_id", s.file.id, "connection_id", s.id)
		if decision := connectionFaults[2].Recovery(); decision.Emit {
			fileLogger.Info("SQLite subsequent native close confirmed", "operation", "connection_close_recovered", "owner_id", s.file.id, "connection_id", s.id, "suppressed", decision.Suppressed)
		}
		terminalObserved = true
	}()
	fileLogger.Info("SQLite native connection admission closed", "operation", "connection_stopped", "owner_id", s.file.id, "connection_id", s.id)
	stopObserved = true
}

// Close 业务作用：用本次预算观察原连接的真实关闭，不以调用取消或等待超时提前释放文件引用。
// 参数说明：
// - ctx：本次等待取消及期限，nil拒绝，实际关闭沿原唯一责任继续。
// 返回：实际原生及日志完成才返回保存结果；期限或取消固定拒绝，关闭未确认仍保留原文件权威。
func (o *ConnectionOwner) Close(ctx context.Context) error {
	if o == nil || o.state == nil || ctx == nil {
		return ErrConnectionClosed
	}
	original := o.state
	original.stop()
	var timeout <-chan time.Time
	if deadline, exists := ctx.Deadline(); exists {
		timer := time.NewTimer(max(0, time.Until(deadline)))
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-original.done:
	default:
		if err := ctx.Err(); err != nil {
			if err == context.DeadlineExceeded {
				original.observeWait(context.DeadlineExceeded)
				return context.DeadlineExceeded
			}
			original.observeWait(context.Canceled)
			return context.Canceled
		}
		select {
		case <-original.done:
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				original.observeWait(context.DeadlineExceeded)
				return context.DeadlineExceeded
			}
			original.observeWait(context.Canceled)
			return context.Canceled
		case <-timeout:
			original.observeWait(context.DeadlineExceeded)
			return context.DeadlineExceeded
		}
	}
	original.mu.Lock()
	err := original.closeErr
	original.mu.Unlock()
	if decision := connectionFaults[1].Recovery(); decision.Emit {
		fileLogger.Info("SQLite native close wait completed", "operation", "connection_wait_recovered", "owner_id", original.file.id, "connection_id", original.id, "suppressed", decision.Suppressed)
	}
	return err
}

// observeWait 业务作用：在原生或关闭日志尚未退出时独立观察等待失败，不递归投递到可能阻塞的普通输出。
// 参数说明：
// - reason：本包固定取消或期限类别。
// 返回：有限独立诊断，期限WARN、普通取消DEBUG，不改变原生关闭、文件引用或调用完成事实。
func (s *connectionState) observeWait(reason error) {
	if decision := connectionFaults[1].Failure(); decision.Emit {
		level, label := nalog.LevelWarn, "deadline_exceeded"
		if reason == context.Canceled {
			level, label = nalog.LevelDebug, "canceled"
		}
		_ = nalog.Diagnostic(level, "natx-sqlite", "connection_wait", label, slog.Uint64("connection_id", s.id), slog.Uint64("owner_id", s.file.id), slog.Uint64("suppressed", decision.Suppressed))
	}
}

// Snapshot 业务作用：观察原连接实际析构与关闭结果，不执行SQL或把旧能力事实当成新的业务准入。
// 参数说明: 无。
// 返回：独立生命周期状态；Closed仅代表原生已确认退出，终态日志仍可能尚未完成。
func (o *ConnectionOwner) Snapshot() (ConnectionSnapshot, error) {
	if o == nil || o.state == nil {
		return ConnectionSnapshot{}, ErrConnectionClosed
	}
	s := o.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return ConnectionSnapshot{
		OwnerID:          s.id,
		FileOwnerID:      s.file.id,
		Stopping:         s.stopping,
		Closing:          s.closing,
		Closed:           s.closed,
		CloseFailed:      s.closeErr != nil,
		ActiveOperations: s.active,
	}, nil
}

// String 业务作用：默认格式化不展开本地路径、原生句柄或内部策略状态。
// 参数说明: 无。
// 返回：固定类型摘要，真实能力需显式调用Capabilities。
func (o ConnectionOwner) String() string {
	return "natxsqlite.ConnectionOwner"
}

// GoString 业务作用：详细格式化同样保护原连接材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o ConnectionOwner) GoString() string {
	return o.String()
}

// LogValue 业务作用：结构化日志不自动遍历原生连接及文件材料。
// 参数说明: 无。
// 返回：固定摘要，不执行SQL或等待关闭。
func (o ConnectionOwner) LogValue() slog.Value {
	return slog.StringValue(o.String())
}
