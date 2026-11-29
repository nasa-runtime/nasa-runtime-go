package nametrics_http

import (
	"context"
	"errors"
	"sync"
	"time"

	metrics "nasa/nametrics-core"
)

// RemoteWriteSchedule 固定周期采样、等待队列、顺序重试及停机预算。
type RemoteWriteSchedule struct {
	Interval             time.Duration
	CollectionTimeout    time.Duration
	SnapshotLimits       metrics.SnapshotLimits
	QueueCapacity        int
	RetryMaxAttempts     int
	RetryBackoff         time.Duration
	ShutdownDrainTimeout time.Duration
}

// RemoteWriteExporter 持有周期采样与发送任务的原生命周期。
type RemoteWriteExporter struct {
	state *remoteWriteExportState
}

// RemoteWriteStats 汇总等待、实际发送和排干事实。累计量饱和后保持最大值。
type RemoteWriteStats struct {
	QueueCapacity int
	Waiting       int
	Sending       bool
	Stopping      bool
	Drained       bool
	Queued        uint64
	Accepted      uint64
	Failed        uint64
	Dropped       uint64
	Discarded     uint64
	Attempts      uint64
}

type remoteWriteExportState struct {
	writer     *RemoteWriter
	reader     metrics.Reader
	schedule   RemoteWriteSchedule
	stopReads  context.CancelFunc
	stopWrites context.CancelFunc
	stop       chan struct{}
	changed    chan struct{}
	done       chan struct{}
	mu         sync.Mutex
	queue      [][]byte
	sending    bool
	stopping   bool
	drained    bool
	queued     saturatedCounter
	accepted   saturatedCounter
	failed     saturatedCounter
	dropped    saturatedCounter
	discarded  saturatedCounter
	attempts   saturatedCounter
}

// DefaultRemoteWriteSchedule 业务作用：为常驻指标推送提供有限且独立于业务请求的默认时序。
// 参数说明: 无。
// 返回：10秒周期、2秒采集、8个等待批次、首次尝试与3秒停机排干预算。
func DefaultRemoteWriteSchedule() RemoteWriteSchedule {
	return RemoteWriteSchedule{
		Interval:             10 * time.Second,
		CollectionTimeout:    2 * time.Second,
		SnapshotLimits:       metrics.DefaultSnapshotLimits(),
		QueueCapacity:        8,
		RetryMaxAttempts:     1,
		RetryBackoff:         500 * time.Millisecond,
		ShutdownDrainTimeout: 3 * time.Second,
	}
}

// Start 业务作用：为原来源启动一个采样者和一个发送者，隔离等待批次或远端延迟对业务的影响。
// 参数说明：
// - ctx：指标出口的宿主生命周期，取消触发停止采样和有界排干。
// - reader：借用的冻结快照来源，由宿主在本出口实际排干后关闭。
// - schedule：完整正预算，可显式配置零停机排干时间以立即取消发送。
// 返回：正在运行的出口，首批立即采样并异步提交。无效条件下不调用来源或发起请求。
func (w *RemoteWriter) Start(ctx context.Context, reader metrics.Reader, schedule RemoteWriteSchedule) (*RemoteWriteExporter, error) {
	if ctx == nil || reader == nil || w == nil || w.client == nil ||
		schedule.Interval < time.Second || schedule.Interval > 300*time.Second ||
		w.timeout < 100*time.Millisecond || w.timeout > 30*time.Second || w.timeout >= schedule.Interval ||
		schedule.CollectionTimeout < 100*time.Millisecond || schedule.CollectionTimeout > 30*time.Second ||
		schedule.SnapshotLimits.MaxLabelBytes < 1 || schedule.SnapshotLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes ||
		schedule.QueueCapacity < 1 || schedule.QueueCapacity > 64 ||
		schedule.RetryMaxAttempts < 1 || schedule.RetryMaxAttempts > 3 ||
		schedule.RetryBackoff < 100*time.Millisecond || schedule.RetryBackoff > 5*time.Second ||
		schedule.ShutdownDrainTimeout < 0 || schedule.ShutdownDrainTimeout > 30*time.Second {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 宿主停止后立刻撤销采样，发送的取消权由独立排干预算持有。
	readCtx, stopReads := context.WithCancel(ctx)
	writeCtx, stopWrites := context.WithCancel(context.WithoutCancel(ctx))
	s := &remoteWriteExportState{
		writer:     w,
		reader:     reader,
		schedule:   schedule,
		stopReads:  stopReads,
		stopWrites: stopWrites,
		stop:       make(chan struct{}),
		changed:    make(chan struct{}, 1),
		done:       make(chan struct{}),
		queue:      make([][]byte, 0, schedule.QueueCapacity),
	}
	producerDone, senderDone := make(chan struct{}), make(chan struct{})
	go s.produce(readCtx, producerDone)
	go s.consume(writeCtx, senderDone)
	go s.supervise(ctx, producerDone, senderDone)
	return &RemoteWriteExporter{state: s}, nil
}

// StopAdmission 业务作用：撤销新批次入队资格，允许已有批次在停机预算内继续投递。
// 参数说明: 无。
// 返回：幂等且同步撤销采样资格；实际任务退出通过 Wait 观察。
func (e *RemoteWriteExporter) StopAdmission() {
	if e != nil && e.state != nil {
		e.state.stopAdmission()
	}
}

// stopAdmission 业务作用：把关闭资格与采样入队放在同一临界区，避免停机后提交新批次。
// 参数说明: 无。
// 返回：首次停止同步取消采样并发出终止信号，零排干预算同时撤销发送。
func (s *remoteWriteExportState) stopAdmission() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return
	}
	// 持有队列锁撤销资格，采样回调即使晚到也不能把新批次交给发送者。
	s.stopping = true
	s.stopReads()
	if s.schedule.ShutdownDrainTimeout == 0 {
		s.stopWrites()
	}
	close(s.stop)
}

// Wait 业务作用：等待原来源读取、响应关闭和真实任务退出后归还宿主的依赖关闭权。
// 参数说明：
// - ctx：只约束本次观察等待，不改变发送任务或排干预算。
// 返回：两个任务均已退出时成功，否则交付观察取消、期限或无效参数错误。
func (e *RemoteWriteExporter) Wait(ctx context.Context) error {
	if ctx == nil || e == nil || e.state == nil {
		return ErrInvalid
	}
	select {
	case <-e.state.done:
		return nil
	default:
	}
	select {
	case <-e.state.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Snapshot 业务作用：观察本出口的真实占用、损失、确认和关闭状态。
// 参数说明: 无。
// 返回：状态及饱和累计量。阶段累计量分别读取，随实际工序独立推进。
func (e *RemoteWriteExporter) Snapshot() (RemoteWriteStats, error) {
	if e == nil || e.state == nil {
		return RemoteWriteStats{}, ErrInvalid
	}
	s := e.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return RemoteWriteStats{
		QueueCapacity: s.schedule.QueueCapacity,
		Waiting:       len(s.queue),
		Sending:       s.sending,
		Stopping:      s.stopping,
		Drained:       s.drained,
		Queued:        s.queued.value.Load(),
		Accepted:      s.accepted.value.Load(),
		Failed:        s.failed.value.Load(),
		Dropped:       s.dropped.value.Load(),
		Discarded:     s.discarded.value.Load(),
		Attempts:      s.attempts.value.Load(),
	}, nil
}

// supervise 业务作用：把宿主停机和出口排干结合，等待依赖调用真正归还后才发布终态。
// 参数说明：
// - parent：可撤销出口生产资格的宿主生命周期。
// - producerDone：采集者真实退出信号。
// - senderDone：发送者真实退出信号。
// 返回：取消写入及清理待发正文后，两方都退出才完成排干。
func (s *remoteWriteExportState) supervise(parent context.Context, producerDone, senderDone <-chan struct{}) {
	select {
	case <-parent.Done():
		s.stopAdmission()
	case <-s.stop:
	}
	timer := time.AfterFunc(s.schedule.ShutdownDrainTimeout, s.stopWrites)
	<-senderDone
	timer.Stop()
	s.stopWrites()
	s.mu.Lock()
	s.discarded.add(uint64(len(s.queue)))
	clear(s.queue)
	s.queue = nil
	s.mu.Unlock()
	<-producerDone
	s.mu.Lock()
	s.drained = true
	close(s.done)
	s.mu.Unlock()
}

// produce 业务作用：固定周期采集并完整编码，每批统一的时间戳随成功采集严格前进。
// 参数说明：
// - ctx：停止时立即撤销的采样与编码资格。
// - done：只在原读取任务实际退出后关闭。
// 返回：首次立即读取，后续跟随固定周期。关闭或来源异常终止时归还任务责任。
func (s *remoteWriteExportState) produce(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	defer s.stopAdmission()
	ticker := time.NewTicker(s.schedule.Interval)
	defer ticker.Stop()
	var previous int64
	for ctx.Err() == nil {
		timestamp := max(time.Now().UnixMilli(), previous+1)
		batch, err := s.capture(ctx, timestamp)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			s.failed.add(1)
		} else {
			previous = timestamp
			s.enqueue(batch)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// capture 业务作用：在单次采集期限内冻结来源批次，来源异常时保留出口的恢复能力。
// 参数说明：
// - ctx：原采样生命周期。
// - timestamp：同一批所有序列共用的 Unix 毫秒。
// 返回：完整 Snappy 批次或失败。等待来源实际退出以约束快照并发。
func (s *remoteWriteExportState) capture(ctx context.Context, timestamp int64) (batch []byte, err error) {
	ctx, cancel := context.WithTimeout(ctx, s.schedule.CollectionTimeout)
	defer cancel()
	defer func() {
		if recover() != nil {
			batch, err = nil, ErrInvalid
		}
	}()
	snapshot, err := s.reader.Snapshot(ctx, s.schedule.SnapshotLimits)
	if err != nil {
		return nil, err
	}
	return snapshot.RemoteWrite(ctx, timestamp, s.writer.limits)
}

// enqueue 业务作用：完整接收一个新批次，满容量时只放弃最旧的等待批次。
// 参数说明：
// - batch：已完整编码、独占所有权的批次。
// 返回：唤醒发送者或在关闭后拒绝入队，发送中的批次始终保留其原重试权。
func (s *remoteWriteExportState) enqueue(batch []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return
	}
	if len(s.queue) == cap(s.queue) {
		// 只替换队列中的最旧等待数据，发送者已经取走的正文不受容量冲击。
		copy(s.queue, s.queue[1:])
		s.queue = s.queue[:len(s.queue)-1]
		s.dropped.add(1)
	}
	s.queue = append(s.queue, batch)
	s.queued.add(1)
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

// consume 业务作用：按等待队列顺序发送，每次只允许一个实际请求与响应关闭责任。
// 参数说明：
// - ctx：独立发送期限的生命周期，停机排干到期后取消。
// - done：所有真实发送及清理退出后关闭。
// 返回：停机时排空或取消余批，异步回调异常退出时记录未确认批次并撤销生产资格。
func (s *remoteWriteExportState) consume(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	defer s.stopAdmission()
	defer func() {
		_ = recover()
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.sending {
			s.sending = false
			s.failed.add(1)
		}
	}()
	for ctx.Err() == nil {
		s.mu.Lock()
		if len(s.queue) == 0 {
			stopping := s.stopping
			s.mu.Unlock()
			if stopping {
				return
			}
			select {
			case <-s.changed:
			case <-s.stop:
			case <-ctx.Done():
			}
			continue
		}
		batch := s.queue[0]
		copy(s.queue, s.queue[1:])
		s.queue[len(s.queue)-1] = nil
		s.queue = s.queue[:len(s.queue)-1]
		s.sending = true
		s.mu.Unlock()
		if s.dispatch(ctx, batch) {
			s.accepted.add(1)
		} else if ctx.Err() != nil {
			// 停机撤销发送资格时剩余未确认批次按停机丢弃记录，已确认批次保留原接收事实。
			s.discarded.add(1)
		} else {
			s.failed.add(1)
		}
		s.mu.Lock()
		s.sending = false
		s.mu.Unlock()
	}
}

// dispatch 业务作用：在单个周期内以完全相同的正文重试未确认批次，保持实际提交顺序。
// 参数说明：
// - ctx：原发送任务及独立排干期限。
// - batch：冻结且本次所有尝试重用的完整协议正文。
// 返回：已收到任一2xx时成功，永久拒绝、耗尽或取消均结束本批。
func (s *remoteWriteExportState) dispatch(ctx context.Context, batch []byte) bool {
	ctx, cancel := context.WithTimeout(ctx, s.schedule.Interval)
	defer cancel()
	for attempt := 1; attempt <= s.schedule.RetryMaxAttempts && ctx.Err() == nil; attempt++ {
		s.attempts.add(1)
		receipt, err := s.writer.sendBatch(ctx, batch)
		if receipt.Accepted {
			return true
		}
		if !errors.Is(err, ErrRemoteWriteRetryable) || attempt == s.schedule.RetryMaxAttempts || ctx.Err() != nil {
			return false
		}
		// 退避与所有网络尝试共享旧批次预算，旧批次退出前不允许新批次越过它。
		timer := time.NewTimer(s.schedule.RetryBackoff)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return false
		}
	}
	return false
}
