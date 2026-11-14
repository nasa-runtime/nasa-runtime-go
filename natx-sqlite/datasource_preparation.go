package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

var ErrDataSourcePreparation = errors.New("natx-sqlite: invalid datasource preparation")
var ErrDataSourcePreparationUsed = errors.New("natx-sqlite: datasource preparation already used")

var preparationSequence atomic.Uint64
var preparationFaults [3]nalog.EventGate

// DataSourcePreparation在首次文件或宿主调用之前提供原准备责任的关闭端；副本共享单次打开及收尾。
type DataSourcePreparation struct {
	state *dataSourcePreparationState
}

type DataSourcePreparationSnapshot struct {
	Started     bool
	Finished    bool
	Prepared    bool
	Stopping    bool
	Closing     bool
	Closed      bool
	CloseFailed bool
}

type dataSourcePreparationState struct {
	mu              sync.Mutex
	id              uint64
	name            string
	options         DataSourceOptions
	started         bool
	finished        bool
	prepared        bool
	stopping        bool
	closeStarted    bool
	closing         bool
	closed          bool
	closeErr        error
	fileCloseFailed bool
	file            *fileState
	source          *dataSourceState
	reference       *fileReference
	factoryDone     chan struct{}
	done            chan struct{}
}

// NewDataSourcePreparation 业务作用：冻结来源声明并提前提供单次准备控制端，使未交付owner的异常初始化也有可观察关闭责任。
// 参数说明：
// - name：固定来源名称，不安装全局注册。
// - options：完整文件、原生策略、池容量与预算。
// 返回：纯内存准备声明，不打开文件、不调用context或诊断IO；无效声明或进程身份耗尽拒绝，宿主须显式Open或Close。
func NewDataSourcePreparation(name string, options DataSourceOptions) (*DataSourcePreparation, error) {
	if !validDataSourceName(name) || options.Validate() != nil {
		return nil, ErrDataSourcePreparation
	}
	var id uint64
	for {
		previous := preparationSequence.Load()
		if previous == ^uint64(0) {
			return nil, ErrDataSourcePreparation
		}
		if preparationSequence.CompareAndSwap(previous, previous+1) {
			id = previous + 1
			break
		}
	}
	options.File.Path = strings.Clone(options.File.Path)
	return &DataSourcePreparation{state: &dataSourcePreparationState{
		id:          id,
		name:        strings.Clone(name),
		options:     options,
		factoryDone: make(chan struct{}),
		done:        make(chan struct{}),
	}}, nil
}

// Open 业务作用：同步执行本准备声明的唯一打开，原context、日志、随机身份和原生工厂全部退出前保留准备责任。
// 参数说明：
// - ctx：原独立启动预算，沿OpenOwned同一文件和原生协议核对，不转为后台打开。
// 返回：完整准备后交付原owner；失败或异常自动撤销准入并启动真实收尾，panic及Goexit保持原语义，Close可从其它调用有界等待，不重放打开。
func (p *DataSourcePreparation) Open(ctx context.Context) (owner *DataSourceOwner, err error) {
	if p == nil || p.state == nil {
		return nil, ErrDataSourcePreparation
	}
	original := p.state
	original.mu.Lock()
	if original.stopping {
		original.mu.Unlock()
		observePreparationUnavailable(original.id)
		return nil, ErrDataSourceClosed
	}
	if original.started {
		original.mu.Unlock()
		observePreparationUnavailable(original.id)
		return nil, ErrDataSourcePreparationUsed
	}
	original.started = true
	original.mu.Unlock()
	delivered := false
	defer func() {
		if !delivered {
			// 失败和异常先撤销原文件及来源权限；仍运行的日志、工厂和defer不能被等待取消提前归还。
			original.stop()
		}
		original.mu.Lock()
		reference := original.reference
		original.reference = nil
		original.mu.Unlock()
		if reference != nil {
			reference.release()
		}
		original.mu.Lock()
		original.finished = true
		close(original.factoryDone)
		original.mu.Unlock()
	}()
	owner, err = openOwned(ctx, original.name, original.options, original)
	if err != nil {
		return nil, err
	}
	original.mu.Lock()
	stopping := original.stopping
	if !stopping {
		original.prepared = true
	}
	original.mu.Unlock()
	if stopping {
		return nil, ErrDataSourceClosed
	}
	delivered = true
	return owner, nil
}

// observeOpening 业务作用：在原OpenTimeout已经固定后记录本次准备，诊断等待不得续期或先于原SQL域门禁。
// 参数说明: 无。
// 返回：固定INFO及有限恢复，调用者须在诊断后再次复验停止与原预算，未通过不开始文件IO。
func (s *dataSourcePreparationState) observeOpening() {
	fileLogger.Info("SQLite datasource preparation started", "operation", "source_preparation_started", "preparation_id", s.id)
	if event := preparationFaults[0].Recovery(); event.Emit {
		fileLogger.Info("SQLite subsequent datasource preparation accepted", "operation", "source_preparation_recovered", "preparation_id", s.id, "suppressed", event.Suppressed)
	}
}

// attachFile 业务作用：在文件取得日志和任何外部停止之前锚定原文件，防止初始化观察尚未退出就释放锁。
// 参数说明：
// - file：本次刚取得、尚未交付的固定文件状态。
// 返回：保留独立引用并登记原目标；已有停止先保护原文件，引用只由Open实际退出归还，不占Native容量。
func (s *dataSourcePreparationState) attachFile(file *fileState) error {
	reference, err := file.retain()
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.file, s.reference = file, reference
	stopping := s.stopping
	s.mu.Unlock()
	if stopping {
		file.stop()
	}
	return nil
}

// attachSource 业务作用：把完整构造但尚未预热交付的原来源纳入准备关闭端，停止不得绕开部分原生责任。
// 参数说明：
// - source：本次固定来源状态及其文件根。
// 返回：保存同一原目标；已停止时立即保护来源，后续预算拒绝新预热，不调用诊断IO。
func (s *dataSourcePreparationState) attachSource(source *dataSourceState) {
	s.mu.Lock()
	s.source = source
	stopping := s.stopping
	s.mu.Unlock()
	if stopping {
		source.stop()
	}
}

// StopAdmission 业务作用：无IO封闭准备及已登记来源或文件，尚未进入的Open永久拒绝，已有工厂继续承担真实退出责任。
// 参数说明: 无。
// 返回：保护先行并交接唯一收尾，不等待日志或强制关闭仍在使用的文件、原生和外部保活。
func (p *DataSourcePreparation) StopAdmission() {
	if p != nil && p.state != nil {
		p.state.stop()
	}
}

// stop 业务作用：同步撤销本次准备权限并串行交接唯一收尾，关闭观察不启动或重放工厂。
// 参数说明: 无。
// 返回：实际关闭在锁外继续；未开始的声明直接封口，进行中的factoryDone只由原Open真实退出关闭。
func (s *dataSourcePreparationState) stop() {
	s.mu.Lock()
	s.stopping = true
	if !s.started && !s.finished {
		s.finished = true
		close(s.factoryDone)
	}
	file, source := s.file, s.source
	start := !s.closeStarted
	if start {
		s.closeStarted = true
		s.closing = true
	}
	s.mu.Unlock()
	// 文件和来源先进入保护态，再交接任何关闭日志；原工厂引用会阻止尚未退出的准备步骤提前放锁。
	if source != nil {
		source.stop()
	} else if file != nil {
		file.stop()
	}
	if start {
		go s.close()
	}
}

// close 业务作用：等待原准备全部退出，再观察同一Native和文件关闭，未确认部分文件退出时保留原失败不盲目重试。
// 参数说明: 无。
// 返回：done包含真实工厂、关闭及终态观察；异常诊断也先保留失败，物理失证不会变成Closed。
func (s *dataSourcePreparationState) close() {
	started, terminal := false, false
	defer func() {
		s.mu.Lock()
		s.closing = false
		s.mu.Unlock()
		close(s.done)
	}()
	defer func() {
		_ = recover()
		if !started || !terminal {
			s.mu.Lock()
			if s.closeErr == nil {
				s.closeErr = ErrFileObservation
			}
			s.mu.Unlock()
			_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "source_preparation_close", "observation_failed", slog.Uint64("preparation_id", s.id))
		}
	}()
	defer func() {
		// 即使关闭开始诊断异常退出，原工厂和物理关闭仍由本defer真实等待，不能只记录观察失败便关闭done。
		s.drain()
		terminal = true
	}()
	fileLogger.Info("SQLite datasource preparation admission closed", "operation", "source_preparation_stopped", "preparation_id", s.id)
	started = true
}

// drain 业务作用：在准备工厂及其全部日志实际退出后确认原Native和文件归还，不重试未知物理关闭。
// 参数说明: 无。
// 返回：保存原物理状态和固定关闭结果，终态诊断仍由同一关闭责任完成。
func (s *dataSourcePreparationState) drain() {
	<-s.factoryDone
	s.mu.Lock()
	file, source, failed := s.file, s.source, s.fileCloseFailed
	s.mu.Unlock()
	var err error
	closed := false
	switch {
	case source != nil:
		err = (&DataSourceOwner{state: source}).Close(context.Background())
		source.mu.Lock()
		closed = source.closed
		source.mu.Unlock()
	case file != nil:
		err = (&FileOwner{state: file}).Close(context.Background())
		file.mu.Lock()
		closed = file.closed
		file.mu.Unlock()
	case failed:
		err = ErrFileClose
	default:
		closed = true
	}
	s.mu.Lock()
	s.closed, s.closeErr = closed, err
	s.mu.Unlock()
	if err != nil {
		if event := preparationFaults[2].Failure(); event.Emit {
			_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "source_preparation_close", "close_unconfirmed_or_unobserved", slog.Uint64("preparation_id", s.id), slog.Bool("physical_closed", closed), slog.Uint64("suppressed", event.Suppressed))
		}
	} else {
		fileLogger.Info("SQLite datasource preparation closed", "operation", "source_preparation_closed", "preparation_id", s.id)
		if event := preparationFaults[2].Recovery(); event.Emit {
			fileLogger.Info("SQLite subsequent datasource preparation close confirmed", "operation", "source_preparation_close_recovered", "preparation_id", s.id, "suppressed", event.Suppressed)
		}
	}
}

// Close 业务作用：停止本次准备并用独立观察预算等待原工厂、Native、文件及收尾日志，不把超时当成资源已释放。
// 参数说明：
// - ctx：仅本次关闭观察预算，nil拒绝；不更改原Open预算或解除其它保活。
// 返回：真实收尾完成后的固定关闭结果；未知关闭保留失败，观察取消或期限不改变后台收尾，同一控制端可重复观察。
func (p *DataSourcePreparation) Close(ctx context.Context) error {
	if p == nil || p.state == nil || ctx == nil {
		return ErrDataSourcePreparation
	}
	original := p.state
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
		if err := normalizedDataSourceContext(ctx); err != nil {
			original.observeWait(err)
			return err
		}
		select {
		case <-original.done:
		case <-ctx.Done():
			err := normalizedDataSourceContext(ctx)
			if err == nil {
				err = context.Canceled
			}
			original.observeWait(err)
			return err
		case <-timeout:
			original.observeWait(context.DeadlineExceeded)
			return context.DeadlineExceeded
		}
	}
	original.mu.Lock()
	err := original.closeErr
	closed := original.closed
	original.mu.Unlock()
	if event := preparationFaults[1].Recovery(); event.Emit {
		fileLogger.Info("SQLite datasource preparation close observation completed", "operation", "source_preparation_wait_recovered", "preparation_id", original.id, "physical_closed", closed, "suppressed", event.Suppressed)
	}
	return err
}

// observePreparationUnavailable 业务作用：以固定限频记录准备已使用或已停止，不因宿主重试建立额外状态或重放打开。
// 参数说明：
// - id：本次原准备进程身份。
// 返回：有界WARN，无文件、context或错误正文，不持准备锁。
func observePreparationUnavailable(id uint64) {
	if event := preparationFaults[0].Failure(); event.Emit {
		fileLogger.Warn("SQLite datasource preparation unavailable", "operation", "source_preparation_rejected", "preparation_id", id, "suppressed", event.Suppressed)
	}
}

// observeWait 业务作用：固定有界记录准备关闭尚未完成的观察，不投递到可能阻塞原工厂的普通日志路径。
// 参数说明：
// - reason：框架规范化取消或期限，不展开宿主错误。
// 返回：取消DEBUG、期限WARN的独立诊断，不改变工厂、文件或done责任。
func (s *dataSourcePreparationState) observeWait(reason error) {
	if event := preparationFaults[1].Failure(); event.Emit {
		level, label := nalog.LevelWarn, "deadline_exceeded"
		if reason == context.Canceled {
			level, label = nalog.LevelDebug, "canceled"
		}
		_ = nalog.Diagnostic(level, "natx-sqlite", "source_preparation_wait", label, slog.Uint64("preparation_id", s.id), slog.Uint64("suppressed", event.Suppressed))
	}
}

// Snapshot 业务作用：只读观察原准备与关闭责任，Finished仅代表Open实际退出，不能代替Native及文件关闭。
// 参数说明: 无。
// 返回：独立本地快照，不执行context、日志、文件或SQL；零句柄拒绝，Prepared和Closed为历史事实不恢复执行资格。
func (p *DataSourcePreparation) Snapshot() (DataSourcePreparationSnapshot, error) {
	if p == nil || p.state == nil {
		return DataSourcePreparationSnapshot{}, ErrDataSourcePreparation
	}
	original := p.state
	original.mu.Lock()
	defer original.mu.Unlock()
	return DataSourcePreparationSnapshot{
		Started:     original.started,
		Finished:    original.finished,
		Prepared:    original.prepared,
		Stopping:    original.stopping,
		Closing:     original.closing,
		Closed:      original.closed,
		CloseFailed: original.closeErr != nil,
	}, nil
}

// String 业务作用：准备关闭端默认展示不展开文件声明、原来源或内部责任。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p DataSourcePreparation) String() string {
	return "natxsqlite.DataSourcePreparation"
}

// GoString 业务作用：详细展示也保护原准备材料与关闭控制。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p DataSourcePreparation) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不自动读取原准备声明或实际文件状态。
// 参数说明: 无。
// 返回：固定摘要。
func (p DataSourcePreparation) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
