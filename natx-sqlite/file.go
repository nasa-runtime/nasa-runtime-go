// Package natxsqlite 提供SQLite文件权威、受检原生池、有界SQL、环境事务、原生执行观察、存储压力、固定维护、独立备份与恢复到新文件。
// 文件权威不代表内容可信；实际原生退出之前持续保留文件锁，宿主必须显式关闭owner。
package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

var ErrFileInvalid = errors.New("natx-sqlite: invalid private file declaration")
var ErrFileOwned = errors.New("natx-sqlite: file authority already held")
var ErrFileCapacity = errors.New("natx-sqlite: file authority capacity exceeded")
var ErrFileIdentity = errors.New("natx-sqlite: private file identity rejected")
var ErrFileClosed = errors.New("natx-sqlite: file authority admission closed")
var ErrFileClose = errors.New("natx-sqlite: file authority close unconfirmed")
var ErrFileObservation = errors.New("natx-sqlite: file close observation failed")
var ErrFileUnsupported = errors.New("natx-sqlite: private file authority unavailable on this platform")

const MaxFileOwners = 1024
const maxFileReferences = 1024

var fileLogger = nalog.For("natx-sqlite")
var fileSequence atomic.Uint64
var fileFaults [5]nalog.EventGate

type FileOptions struct {
	Path                    string
	CreateIfMissing         bool
	CreateParentDirectories bool
	ReadOnly                bool
}

// Validate 业务作用：在任何文件IO之前核对本地文件声明的纯语法和创建权限，不把配置有效性当作文件身份已验证。
// 参数说明: 无。
// 返回：路径与只读/创建选择相容时nil；不解析符号链接、不创建目录、不取得文件权威。
func (o FileOptions) Validate() error {
	if len(o.Path) == 0 || len(o.Path) > 4096 || !utf8.ValidString(o.Path) || strings.TrimSpace(o.Path) == "" || strings.ContainsFunc(o.Path, unicode.IsControl) {
		return ErrFileInvalid
	}
	if strings.ContainsAny(o.Path, "?#") || strings.Contains(o.Path, "://") || strings.HasPrefix(o.Path, "file:") || o.Path == ":memory:" || strings.HasSuffix(o.Path, "/") {
		return ErrFileInvalid
	}
	if o.ReadOnly && (o.CreateIfMissing || o.CreateParentDirectories) {
		return ErrFileInvalid
	}
	leaf := filepath.Base(o.Path)
	if leaf == "." || leaf == ".." || leaf == "/" || len(leaf) > 200 || strings.HasPrefix(strings.ToLower(leaf), ".nasa-sqlite-") {
		return ErrFileInvalid
	}
	return nil
}

// FileOwner 是明确的文件权威关闭端，副本共享原实例；调用方必须显式停止并等待实际释放。
type FileOwner struct {
	state *fileState
}

type fileState struct {
	mu                 sync.Mutex
	path               string
	reservationPath    string
	id                 uint64
	reservation        *fileReservation
	files              *ownedFiles
	readOnly           bool
	created            bool
	nativeInit         chan struct{}
	nativePolicy       *ConnectionOptions
	nativeCapabilities *ConnectionCapabilities
	nativeLive         int
	nativeOwners       map[uint64]*connectionState
	nativeLimit        int
	pool               *dataSourceState
	publication        *publicationState
	restoration        *restoreState
	logger             *slog.Logger
	references         int
	stopping           bool
	closing            bool
	closed             bool
	finished           bool
	fault              error
	closeErr           error
	done               chan struct{}
}

type fileReference struct {
	state        *fileState
	once         sync.Once
	native       bool
	connectionID uint64
}

type fileReservation struct {
	id    uint64
	files *ownedFiles
	state *fileState
}

var fileProcess = struct {
	sync.Mutex
	owners map[string]*fileReservation
}{owners: make(map[string]*fileReservation)}

type FileSnapshot struct {
	OwnerID           uint64
	References        int
	NativeConnections int
	Stopping          bool
	Closing           bool
	Closed            bool
	Isolated          bool
	CloseFailed       bool
}

// AcquireFile 业务作用：取得固定私有主文件和稳定owner锁的唯一权威，给随后原生访问建立可保活的文件基础。
// 参数说明：
// - options：原本地路径、仅启动期创建授权及只读选择，不接受URI或内存数据库。
// 返回：完整文件owner及是否本次新建主文件；失败无部分owner，可能保留本次空主文件或稳定锁，不删除既有材料。
func AcquireFile(options FileOptions) (owner *FileOwner, created bool, err error) {
	return acquireFile(options, nil)
}

// acquireFile 业务作用：在文件发布及诊断之前把可选来源准备责任锚定到原文件，异常退出也能由同一控制端等待。
// 参数说明：
// - options：原固定文件声明。
// - preparation：可选原来源准备控制端，仅接受包内固定状态，不执行宿主回调。
// 返回：完整文件owner或原固定失败；部分文件关闭失证先记入准备责任，取得的引用保留到原工厂全部退出。
func acquireFile(options FileOptions, preparation *dataSourcePreparationState) (owner *FileOwner, created bool, err error) {
	files, reservation, created, err := acquireFiles(options)
	if err != nil {
		if preparation != nil && err == ErrFileClose {
			preparation.mu.Lock()
			preparation.fileCloseFailed = true
			preparation.mu.Unlock()
		}
		observeFileFailure(0, 0, "file_acquire", "file_rejected", err == ErrFileOwned || err == ErrFileCapacity)
		return nil, false, err
	}
	state := &fileState{
		path:         files.path,
		id:           reservation.id,
		reservation:  reservation,
		files:        files,
		readOnly:     options.ReadOnly,
		created:      created,
		nativeInit:   make(chan struct{}, 1),
		nativeOwners: make(map[uint64]*connectionState),
		nativeLimit:  MaxNativeConnections,
		logger:       fileLogger,
		done:         make(chan struct{}),
	}
	delivered := false
	defer func() {
		if !delivered {
			// 日志异常也不能丢失已取得的文件关闭责任，候选未交付时沿同一实际关闭流程退役。
			state.stop()
		}
	}()
	if preparation != nil {
		if err := preparation.attachFile(state); err != nil {
			return nil, false, err
		}
	}
	// 进程登记保活实际文件与原生责任，公开句柄不可达不能让Go文件清理先于真实原生析构解除OS锁。
	if !anchorFileAuthority(files.path, reservation, files, state) {
		state.stop()
		observeFileFailure(0, state.id, "file_acquire", "authority_lost", false)
		return nil, false, ErrFileOwned
	}
	if decision := fileFaults[0].Recovery(); decision.Emit {
		state.logger.Info("SQLite file declaration recovered", "operation", "file_acquire_recovered", "owner_id", state.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	state.logger.Info("SQLite private file authority acquired", "operation", "file_acquired", "owner_id", state.id, "created", created)
	owner = &FileOwner{state: state}
	delivered = true
	return owner, created, nil
}

// Path 业务作用：显式交付原父目录已规范化的精确主文件名，供宿主核对数据根。
// 参数说明: 无。
// 返回：原绝对路径；零值拒绝，关闭后仍是历史身份，不授予直接SQL或绕过owner协议写入的权限。
func (o *FileOwner) Path() (string, error) {
	if o == nil || o.state == nil {
		return "", ErrFileInvalid
	}
	return o.state.path, nil
}

// Check 业务作用：在真实文件访问责任下复验原主文件、稳定锁和现存sidecar，漂移后永久撤销该实例的新访问资格。
// 参数说明: 无。
// 返回：所有当前身份及私有权限仍成立时nil；停止或漂移固定拒绝，检查及诊断结束前不释放文件权威。
func (o *FileOwner) Check() error {
	if o == nil || o.state == nil {
		return ErrFileInvalid
	}
	reference, err := o.state.retain()
	if err != nil {
		observeFileFailure(2, o.state.id, "file_reference", "admission_rejected", true)
		return err
	}
	defer reference.release()
	if err := o.state.verifyIdentity(); err != nil {
		return err
	}
	if decision := fileFaults[2].Recovery(); decision.Emit {
		o.state.logger.Info("SQLite file reference observed available", "operation", "file_reference_recovered", "owner_id", o.state.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	return nil
}

// verifyIdentity 业务作用：在已持有真实引用的检查或原生打开边界统一复验文件身份，失效时永久保护原实例。
// 参数说明: 无。
// 返回：原文件证据成立时nil；失效先停止准入再诊断，调用方须保留实际引用至本函数和日志返回。
func (s *fileState) verifyIdentity() error {
	if err := s.files.verify(); err != nil {
		s.mu.Lock()
		if s.fault == nil {
			s.fault = ErrFileIdentity
		}
		s.mu.Unlock()
		// 身份证据失效先永久保护，再记录诊断；重新放回同名文件不能让旧实例恢复访问权。
		s.stop()
		observeFileFailure(1, s.id, "file_verify", "identity_rejected", false)
		return ErrFileIdentity
	}
	return nil
}

// StopAdmission 业务作用：无IO永久撤销原文件实例的新访问，已有真实引用退出后由唯一收尾责任释放锁。
// 参数说明: 无。
// 返回：短本地状态变更完成；不以调用方是否继续等待、公开句柄是否仍存在作为物理完成依据。
func (o *FileOwner) StopAdmission() {
	if o != nil && o.state != nil {
		o.state.stop()
	}
}

// Close 业务作用：停止原实例并有界观察真实引用、文件关闭及终态日志，不用观察超时代替实际释放。
// 参数说明：
// - ctx：本次等待的取消与期限，nil拒绝；不改变原关闭流程或延期已登记实际责任。
// 返回：全部真实文件关闭与日志完成才nil；超时保留权威，关闭未确认固定失败并保留进程登记，后续可重读原结果。
func (o *FileOwner) Close(ctx context.Context) error {
	if o == nil || o.state == nil || ctx == nil {
		return ErrFileInvalid
	}
	o.state.stop()
	select {
	case <-o.state.done:
	default:
		if err := ctx.Err(); err != nil {
			if err == context.DeadlineExceeded {
				o.state.observeWait(context.DeadlineExceeded)
				return context.DeadlineExceeded
			}
			o.state.observeWait(context.Canceled)
			return context.Canceled
		}
		var timeout <-chan time.Time
		if deadline, exists := ctx.Deadline(); exists {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				o.state.observeWait(context.DeadlineExceeded)
				return context.DeadlineExceeded
			}
			timer := time.NewTimer(remaining)
			defer timer.Stop()
			timeout = timer.C
		}
		select {
		case <-o.state.done:
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				o.state.observeWait(context.DeadlineExceeded)
				return context.DeadlineExceeded
			}
			o.state.observeWait(context.Canceled)
			return context.Canceled
		case <-timeout:
			o.state.observeWait(context.DeadlineExceeded)
			return context.DeadlineExceeded
		}
	}
	o.state.mu.Lock()
	err := o.state.closeErr
	o.state.mu.Unlock()
	if decision := fileFaults[4].Recovery(); decision.Emit {
		o.state.logger.Info("SQLite file close wait completed", "operation", "file_wait_completed", "owner_id", o.state.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	return err
}

// observeWait 业务作用：有限观察关闭等待结束但真实文件责任尚未完成的事实，不把调用方超时解释为已解锁。
// 参数说明：
// - reason：本包固定Canceled或DeadlineExceeded，不检查外部错误链。
// 返回：期限WARN、普通取消DEBUG，关闭期间走nalog独立诊断并保留抑制数，不持文件控制锁。
func (s *fileState) observeWait(reason error) {
	if decision := fileFaults[4].Failure(); decision.Emit {
		level, label := nalog.LevelWarn, "deadline_exceeded"
		if reason == context.Canceled {
			level, label = nalog.LevelDebug, "canceled"
		}
		// owner普通关闭日志可能尚未退出，等待失败诊断不能再投递到同一阻塞输出路径。
		_ = nalog.Diagnostic(level, "natx-sqlite", "file_wait", label,
			slog.Uint64("owner_id", s.id),
			slog.Uint64("suppressed", decision.Suppressed),
			slog.Uint64("event_sequence", decision.Sequence),
		)
	}
}

// Snapshot 业务作用：观察同一文件实例的本地准入与真实引用责任，不执行文件IO或证明数据库健康。
// 参数说明: 无。
// 返回：独立计数与状态，Closed只在实际文件释放确认后成立；零值拒绝，不输出原路径。
func (o *FileOwner) Snapshot() (FileSnapshot, error) {
	if o == nil || o.state == nil {
		return FileSnapshot{}, ErrFileInvalid
	}
	s := o.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return FileSnapshot{
		OwnerID:           s.id,
		References:        s.references,
		NativeConnections: s.nativeLive,
		Stopping:          s.stopping,
		Closing:           s.closing,
		Closed:            s.closed,
		Isolated:          s.fault != nil,
		CloseFailed:       s.closeErr != nil,
	}, nil
}

// retain 业务作用：在任何原生打开或受控文件访问前登记真实引用，与关闭裁决共享同一个门禁。
// 参数说明: 无。
// 返回：独立一次归还凭证；停止、隔离或1024真实引用满额时拒绝，不执行外部IO或回调。
func (s *fileState) retain() (*fileReference, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || s.fault != nil {
		return nil, ErrFileClosed
	}
	if s.references >= maxFileReferences {
		return nil, ErrFileCapacity
	}
	s.references++
	return &fileReference{state: s}, nil
}

// release 业务作用：仅在对应真实原生或文件路径全部退出后归还一次引用，最后责任允许唯一物理收尾。
// 参数说明: 无。
// 返回：重复归还无效；不依据取消、等待者消失或逻辑句柄作废提前归还其它引用。
func (r *fileReference) release() {
	r.once.Do(func() {
		s := r.state
		s.mu.Lock()
		s.references--
		if r.native {
			s.nativeLive--
			if owner := s.nativeOwners[r.connectionID]; owner != nil && owner.reference == r {
				delete(s.nativeOwners, r.connectionID)
			}
		}
		s.scheduleCloseLocked()
		s.mu.Unlock()
	})
}

// stop 业务作用：先关闭内存准入，再在没有真实访问时登记唯一收尾，避免同步文件或日志阻塞保护态。
// 参数说明: 无。
// 返回：停止永久生效；不持锁执行文件关闭或日志。
func (s *fileState) stop() {
	s.mu.Lock()
	s.stopping = true
	s.scheduleCloseLocked()
	s.mu.Unlock()
}

// scheduleCloseLocked 业务作用：在最后真实引用退出后交接唯一收尾责任，避免Wait超时或多次停止重复关闭。
// 参数说明: 无。
// 返回：有需要时创建一个受原文件状态保活的收尾；调用方必须持mu，后台完成前保留进程及OS锁。
func (s *fileState) scheduleCloseLocked() {
	if s.stopping && s.references == 0 && !s.closing && !s.finished {
		s.closing = true
		go s.closeFiles()
	}
}

// closeFiles 业务作用：以独立真实责任完成停止诊断、物理文件关闭及终态观察，异常日志也不能遗失文件收尾。
// 参数说明: 无。
// 返回：实际成功才解除进程登记，失败保留登记及仍可持有的锁；done包含终态日志实际退出。
func (s *fileState) closeFiles() {
	stopObserved, terminalObserved := false, false
	defer func() {
		s.mu.Lock()
		s.closing = false
		s.finished = true
		s.mu.Unlock()
		close(s.done)
	}()
	defer func() {
		_ = recover()
		if !stopObserved || !terminalObserved {
			s.mu.Lock()
			if s.closeErr == nil {
				s.closeErr = ErrFileObservation
			}
			s.mu.Unlock()
			_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "file_close", "observation_failed", slog.Uint64("owner_id", s.id))
		}
	}()
	defer func() {
		err := s.files.close()
		s.mu.Lock()
		s.closeErr = err
		s.closed = err == nil
		s.mu.Unlock()
		if err != nil {
			observeFileFailure(3, s.id, "file_close", "close_unconfirmed", false)
			terminalObserved = true
			return
		}
		// 文件关闭已实际确认后才解除本进程权威；稳定锁文件保留原inode，不执行unlink。
		path := s.path
		if s.reservationPath != "" {
			path = s.reservationPath
		}
		releaseFileReservation(path, s.reservation)
		s.logger.Info("SQLite private file authority released", "operation", "file_closed", "owner_id", s.id)
		terminalObserved = true
	}()
	s.logger.Info("SQLite private file admission closed", "operation", "file_stopped", "owner_id", s.id)
	stopObserved = true
}

// reserveFile 业务作用：在文件IO前登记规范路径唯一权威，并限制进程内持有及未确认释放的总数量。
// 参数说明：
// - path：规范父目录与原末级名称组成的固定绝对路径。
// 返回：唯一原登记凭证；同名、1024容量或身份耗尽拒绝，不按任意输入创建额外日志状态。
func reserveFile(path string) (*fileReservation, error) {
	fileProcess.Lock()
	defer fileProcess.Unlock()
	if _, exists := fileProcess.owners[path]; exists {
		return nil, ErrFileOwned
	}
	if len(fileProcess.owners) >= MaxFileOwners || fileSequence.Load() == ^uint64(0) {
		return nil, ErrFileCapacity
	}
	reservation := &fileReservation{id: fileSequence.Add(1)}
	fileProcess.owners[path] = reservation
	return reservation, nil
}

// anchorFileAuthority 业务作用：把实际文件及其关闭状态保活在原有界进程登记中，未确认退出时不依赖公开句柄可达性。
// 参数说明：
// - path：原规范路径，用于复验同一进程登记。
// - reservation：原私有登记凭证，不能替换同名新实例。
// - files：本次实际文件责任，在首个OS打开之前固定，包含未完整取得或关闭未确认的句柄。
// - state：完整文件状态；原文件准备阶段为nil，不撤销已经固定的文件锚点。
// 返回：原登记及原文件仍一致时true；失权false，调用方不得继续打开或交付资源。
func anchorFileAuthority(path string, reservation *fileReservation, files *ownedFiles, state *fileState) bool {
	fileProcess.Lock()
	defer fileProcess.Unlock()
	if reservation == nil || files == nil || fileProcess.owners[path] != reservation {
		return false
	}
	if reservation.files != nil && reservation.files != files || state != nil && state.files != files || reservation.state != nil && reservation.state != state {
		return false
	}
	reservation.files = files
	if state != nil {
		reservation.state = state
	}
	return true
}

// releaseFileReservation 业务作用：仅让原实际释放者撤销其进程登记，迟到旧实例不能删除同名新owner权威。
// 参数说明：
// - path：原规范路径。
// - reservation：本次取得的原凭证引用，不使用可回绕的公开编号作为控制依据。
// 返回：原凭证仍匹配时删除登记，否则保持新实例不变；调用方须已确认文件真实退出。
func releaseFileReservation(path string, reservation *fileReservation) {
	fileProcess.Lock()
	if fileProcess.owners[path] == reservation {
		delete(fileProcess.owners, path)
	}
	fileProcess.Unlock()
}

// observeFileFailure 业务作用：按固定来源记录文件拒绝、身份失效或关闭未确认，不泄漏路径与原OS错误。
// 参数说明：
// - index：固定失败来源。
// - owner：已知原实例身份，未取得为零。
// - operation：固定操作词。
// - reason：固定拒绝原因词。
// - warning：容量或竞争等可控拒绝用WARN，其余用ERROR。
// 返回：限频日志含抑制数，无IO控制锁或任意输入标签。
func observeFileFailure(index int, owner uint64, operation, reason string, warning bool) {
	if decision := fileFaults[index].Failure(); decision.Emit {
		level := slog.LevelError
		if warning {
			level = slog.LevelWarn
		}
		fileLogger.Log(context.Background(), level, "SQLite file operation rejected", "operation", operation, "reason", reason, "owner_id", owner, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// String 业务作用：默认格式化不展开本地路径、文件身份或锁材料。
// 参数说明: 无。
// 返回：固定类型摘要，不等待关闭或执行文件IO。
func (o FileOwner) String() string {
	return "natxsqlite.FileOwner"
}

// GoString 业务作用：详细格式化同样保护原文件材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o FileOwner) GoString() string {
	return o.String()
}

// LogValue 业务作用：结构化日志不自动遍历原路径或私有文件描述符。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o FileOwner) LogValue() slog.Value {
	return slog.StringValue(o.String())
}
