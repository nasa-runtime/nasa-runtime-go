package natxsqlite

import (
	"context"
	"log/slog"
	"time"

	"nasa/natx"
)

type dataSourceBudget struct {
	ctx      context.Context
	done     <-chan struct{}
	deadline time.Time
	source   *dataSourceState
}

type sourceDeadlineContext struct {
	context.Context
	deadline time.Time
	done     <-chan struct{}
}

// OpenOwned 业务作用：为独立私有文件建立受管池及唯一关闭owner，首个真实连接确认后才交付使用资格。
// 参数说明：
// - ctx：原启动取消和期限，文件准备、全部预热及交付日志共享同一固定打开预算。
// - name：固定区分大小写来源名称，不安装全局注册表。
// - options：完整文件、原生策略、物理容量及有限取池/操作预算，进入任何回调前按值固定。
// 返回：完整预热、能力和最终身份/预算成立才交付owner；失败不交付部分来源，真实清理仍保留文件权威。
func OpenOwned(ctx context.Context, name string, options DataSourceOptions) (owner *DataSourceOwner, err error) {
	return openOwned(ctx, name, options, nil)
}

// openOwned 业务作用：沿同一原生准备协议建立来源，并可在交付前把实际关闭对象登记到预先持有的准备控制端。
// 参数说明：
// - ctx：原固定启动预算及独立SQL身份。
// - name：原固定来源名称。
// - options：原完整准备声明。
// - preparation：可选原准备责任，不是宿主工厂或可替换回调。
// 返回：全部准备及交付门禁成立才返回owner；失败或异常仍保留原文件、工厂和Native关闭责任。
func openOwned(ctx context.Context, name string, options DataSourceOptions, preparation *dataSourcePreparationState) (owner *DataSourceOwner, err error) {
	var original *dataSourceState
	var file *FileOwner
	var root, call *fileReference
	delivered := false
	defer func() {
		if call != nil {
			defer call.release()
		}
		if !delivered {
			if original != nil {
				original.stop()
			} else if file != nil {
				if root != nil {
					root.release()
				}
				file.StopAdmission()
			}
			level := slog.LevelError
			if err == context.Canceled {
				level = slog.LevelDebug
			} else if err == context.DeadlineExceeded || err == ErrFileOwned || err == ErrFileCapacity || err == ErrBorrowScope || err == ErrBorrowClosed {
				level = slog.LevelWarn
			}
			if decision := dataSourceFaults[0].Failure(); decision.Emit {
				fileLogger.Log(context.Background(), level, "SQLite datasource preparation rejected", "operation", "source_open", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if ctx == nil || !validDataSourceName(name) || options.Validate() != nil {
		return nil, ErrDataSourceOptions
	}
	// 文件创建与来源发布不随SQL回滚，既有域必须先保留失败，拒绝发生在任何文件打开之前。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		return nil, cause
	}
	if marked := borrowFromContext(ctx); marked != nil {
		return nil, marked.refuse(ErrBorrowScope)
	}
	if !nativeConnectionSupported() {
		return nil, ErrConnectionUnsupported
	}
	deadline := time.Now().Add(options.Connection.OpenTimeout)
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	budget := dataSourceBudget{
		ctx:      ctx,
		done:     ctx.Done(),
		deadline: deadline,
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	if preparation != nil {
		preparation.observeOpening()
		preparation.mu.Lock()
		stopping := preparation.stopping
		preparation.mu.Unlock()
		// 新增准备诊断共享原打开期限；停止或日志迟到都必须在首次文件IO之前拒绝，不能为后续工厂续期。
		if stopping {
			return nil, ErrDataSourceClosed
		}
		if err := budget.check(); err != nil {
			return nil, err
		}
	}
	file, _, err = acquireFile(options.File, preparation)
	if err != nil {
		return nil, err
	}
	root, err = file.state.retain()
	if err != nil {
		return nil, err
	}
	call, err = file.state.retain()
	if err != nil {
		return nil, err
	}
	id, err := nextDataSourceID()
	if err != nil {
		return nil, err
	}
	observer, err := natx.NewSQLiteConnectionWaitObserver(name, id)
	if err != nil {
		return nil, err
	}
	// 原文件与本次调用引用已固定，随机身份读取也由这次启动责任实际等待，不能脱离到后台补造owner身份。
	original = &dataSourceState{
		identity: DataSourceIdentity{
			OwnerID:     id,
			FileOwnerID: file.state.id,
			Name:        name,
		},
		options:      options,
		file:         file,
		root:         root,
		children:     make(map[uint64]*sourceConnection),
		maintenance:  make(chan struct{}, 1),
		cache:        newCacheGeneration(id),
		waitObserver: observer,
		stopped:      make(chan struct{}),
		changed:      make(chan struct{}),
		done:         make(chan struct{}),
	}
	file.state.mu.Lock()
	file.state.nativeLimit = options.MaxConnections
	file.state.pool = original
	file.state.mu.Unlock()
	if preparation != nil {
		preparation.attachSource(original)
	}
	budget.source = original
	// 随机材料读取实际退出后才复验原预算，超时不会被误当作此前文件引用已经释放。
	if err := budget.check(); err != nil {
		return nil, err
	}
	for index := 0; index < max(1, options.MinConnections); index++ {
		original.mu.Lock()
		original.building++
		original.notifyLocked()
		original.mu.Unlock()
		child, err := original.buildNative(budget, false)
		if err != nil {
			return nil, err
		}
		capabilities, err := child.owner.Capabilities()
		if err != nil {
			return nil, err
		}
		if index == 0 {
			original.capabilities = capabilities
		} else if original.capabilities != capabilities {
			return nil, ErrConnectionPolicy
		}
	}
	if err := original.checkStorage(false); err != nil {
		return nil, err
	}
	if err := original.file.Check(); err != nil {
		return nil, err
	}
	original.cache.observe()
	fileLogger.Info("SQLite datasource prepared", "operation", "source_prepared", "source_id", id, "max_connections", options.MaxConnections, "warm_connections", max(1, options.MinConnections))
	if decision := dataSourceFaults[0].Recovery(); decision.Emit {
		fileLogger.Info("SQLite subsequent datasource prepared", "operation", "source_open_recovered", "source_id", id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	// 日志期间可能取消或失去文件身份，真实首连接曾成功不等于此刻仍可发布来源。
	if err := original.file.Check(); err != nil {
		return nil, err
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	original.mu.Lock()
	if original.stopping {
		original.mu.Unlock()
		return nil, ErrDataSourceClosed
	}
	original.prepared = true
	original.mu.Unlock()
	owner = &DataSourceOwner{state: original}
	delivered = true
	return owner, nil
}

// buildNative 业务作用：在已登记的建连责任中同步打开原生，全部工厂及候选检查结束才归还building。
// 参数说明：
// - budget：原启动或取池期限，不在新候选上重置完整预算。
// - leased：新连接是否已为本次独立SQL保留逻辑借用。
// 返回：受检并登记的来源子连接；失败或异常先撤销未交付连接，仍由原生done监督真实析构。
func (s *dataSourceState) buildNative(budget dataSourceBudget, leased bool) (child *sourceConnection, err error) {
	var candidate *ConnectionOwner
	delivered := false
	defer func() {
		if !delivered && candidate != nil {
			candidate.StopAdmission()
		}
		s.mu.Lock()
		s.building--
		s.notifyLocked()
		s.mu.Unlock()
	}()
	if err := budget.check(); err != nil {
		return nil, err
	}
	bound := sourceDeadlineContext{
		Context:  budget.ctx,
		deadline: budget.deadline,
		done:     budget.done,
	}
	candidate, err = OpenConnection(bound, s.file, s.options.Connection)
	if err != nil {
		return nil, err
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	child = s.children[candidate.state.id]
	if s.stopping || child == nil {
		s.mu.Unlock()
		return nil, ErrDataSourceClosed
	}
	child.ready, child.leased = true, leased
	s.notifyLocked()
	s.mu.Unlock()
	delivered = true
	return child, nil
}

// check 业务作用：在来源工作边界核对原宿主取消、固定期限及来源/文件保护状态，不延长任何局部预算。
// 参数说明: 无。
// 返回：原预算仍有效才nil；无源阶段仅检查上下文，源已停止或文件失权固定拒绝。
func (b dataSourceBudget) check() error {
	if err := normalizedDataSourceContext(b.ctx); err != nil {
		return err
	}
	if !time.Now().Before(b.deadline) {
		return context.DeadlineExceeded
	}
	if b.source != nil {
		b.source.mu.Lock()
		stopped := b.source.stopping
		b.source.mu.Unlock()
		b.source.file.state.mu.Lock()
		fileStopped := b.source.file.state.stopping || b.source.file.state.fault != nil
		b.source.file.state.mu.Unlock()
		if fileStopped && !stopped {
			// 文件失权属于整个来源，不能只让当前调用返回失败而仍对外保持来源接纳。
			b.source.stop()
		}
		if stopped || fileStopped {
			return ErrDataSourceClosed
		}
	}
	select {
	case <-b.done:
		return context.Canceled
	default:
		return nil
	}
}

// Deadline 业务作用：向下层交付首次固定的来源阶段期限，宿主后来改写context不能延长建连或SQL。
// 参数说明: 无。
// 返回：固定绝对截止点及true。
func (c sourceDeadlineContext) Deadline() (time.Time, bool) {
	return c.deadline, true
}

// Done 业务作用：复用首次捕获的原取消通知，不在原生准备期间反复执行宿主Done函数。
// 参数说明: 无。
// 返回：原通知，可为nil；真实期限仍由各同步边界及原生合作式回调核对。
func (c sourceDeadlineContext) Done() <-chan struct{} {
	return c.done
}

// Err 业务作用：在原生调用之外收敛原宿主错误并核对固定期限，不执行宿主错误方法。
// 参数说明: 无。
// 返回：nil或固定取消/期限，不能以改变父Deadline重新取得时间。
func (c sourceDeadlineContext) Err() error {
	if err := normalizedDataSourceContext(c.Context); err != nil {
		return err
	}
	if !time.Now().Before(c.deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// nextDataSourceID 业务作用：为独立来源分配单调有界进程身份，耗尽时拒绝重复历史身份。
// 参数说明: 无。
// 返回：唯一正编号；uint64耗尽固定声明错误，无文件IO。
func nextDataSourceID() (uint64, error) {
	for {
		previous := dataSourceSequence.Load()
		if previous == ^uint64(0) {
			return 0, ErrDataSourceOptions
		}
		if dataSourceSequence.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}
