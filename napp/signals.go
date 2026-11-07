package napp

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"sync"

	"nasa/nalog"
)

var (
	ErrSignalBrokerBusy = errors.New("napp: process signal broker already owned")
	ErrSignalWaitBusy   = errors.New("napp: signal receiver already waiting")
	ErrSignalObserver   = errors.New("napp: process signal control failed")
	ErrSignalInput      = errors.New("napp: invalid signal broker input")
	processSignalsMu    sync.Mutex
	processSignalsOwner *SignalBroker
)

type ShutdownSignal uint8

const (
	SignalNone ShutdownSignal = iota
	SignalInterrupt
	SignalTerminate
)

// SignalEvent 只记录首个或首次重复信号；重复是否强退由宿主按应用终态决定。
type SignalEvent struct {
	Signal   ShutdownSignal
	Repeated bool
}

type SignalBrokerState struct {
	OwnerID        uint64
	First          ShutdownSignal
	Repeated       ShutdownSignal
	Received       uint64
	Waiting        bool
	Stopped        bool
	ReaderFinished bool
	Failed         bool
	Closed         bool
}

// SignalBroker 拥有本包唯一进程信号订阅及两个固定控制任务，不执行os.Exit或自动关闭Application；使用后不可复制。
type SignalBroker struct {
	mu              *sync.Mutex
	id              uint64
	ctx             context.Context
	cancel          context.CancelFunc
	native          chan os.Signal
	observed        chan struct{}
	available       chan struct{}
	constructorDone chan struct{}
	readerDone      chan struct{}
	done            chan struct{}
	nextDone        chan struct{}
	first           ShutdownSignal
	repeated        ShutdownSignal
	received        uint64
	firstDelivered  bool
	repeatDelivered bool
	waiting         bool
	stopped         bool
	readerFinished  bool
	failed          bool
	closed          bool
	faults          [3]*nalog.EventGate
}

// StartProcessSignals 业务作用：显式接管本包唯一终止信号订阅，在确认注册后交付独立于业务任务的有界控制面。
// 参数说明：
// - ctx：控制面的生命周期取消来源，取消后停止订阅，不代表应用资源已排干。
// 返回：已注册的owner；已有owner在读取、日志或退出时拒绝替代，非法或取消输入不留下未交付订阅。
func StartProcessSignals(ctx context.Context) (broker *SignalBroker, err error) {
	var owned *SignalBroker
	delivered, launched := false, false
	defer func() {
		observed := false
		defer func() {
			if owned == nil {
				return
			}
			if !observed || !delivered {
				owned.mu.Lock()
				if !observed || err == nil {
					owned.failed = true
				}
				owned.mu.Unlock()
				owned.StopAdmission()
			}
			// 构造的最后一条观测也属于未交付责任，结束前不能释放唯一进程槽位。
			close(owned.constructorDone)
			if !launched {
				signal.Stop(owned.native)
				owned.mu.Lock()
				owned.readerFinished = true
				close(owned.readerDone)
				owned.mu.Unlock()
				owned.finishSignals()
			}
		}()
		observeSignalPlan(err)
		observed = true
	}()
	if ctx == nil {
		return nil, ErrSignalInput
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	running, cancel := context.WithCancel(ctx)
	b := &SignalBroker{
		mu:              new(sync.Mutex),
		id:              applicationSequence.Add(1),
		ctx:             running,
		cancel:          cancel,
		native:          make(chan os.Signal, 2),
		observed:        make(chan struct{}, 1),
		available:       make(chan struct{}, 1),
		constructorDone: make(chan struct{}),
		readerDone:      make(chan struct{}),
		done:            make(chan struct{}),
		faults:          [3]*nalog.EventGate{new(nalog.EventGate), new(nalog.EventGate), new(nalog.EventGate)},
	}
	processSignalsMu.Lock()
	if processSignalsOwner != nil {
		processSignalsMu.Unlock()
		cancel()
		return nil, ErrSignalBrokerBusy
	}
	// 唯一槽位先于操作系统订阅取得，关闭真实结束前不能创建同包替代监听者。
	processSignalsOwner = b
	owned = b
	processSignalsMu.Unlock()
	signal.Notify(b.native, processSignalList()...)
	launched = true
	go b.readProcessSignals()
	go b.observeProcessSignals()
	if err := running.Err(); err != nil {
		return nil, err
	}
	applicationLogger.Info("process signals registered", "operation", "signals_start", "signal_owner_id", b.id)
	if b.Snapshot().Failed {
		return nil, ErrSignalObserver
	}
	if err := running.Err(); err != nil {
		return nil, err
	}
	delivered = true
	return b, nil
}

// StopAdmission 业务作用：撤销控制面接收和新Next资格，通知独立读取任务解除操作系统订阅。
// 参数说明: 无。
// 返回：无同步I/O，不等待日志或读取任务；真实完成仍须Wait证明。
func (b *SignalBroker) StopAdmission() {
	if b == nil || b.mu == nil {
		return
	}
	b.mu.Lock()
	b.stopped = true
	b.mu.Unlock()
	b.cancel()
}

// Snapshot 业务作用：观察固定信号事实与当前真实控制责任，不把取消等同于订阅已退出。
// 参数说明: 无。
// 返回：首个、首次重复与饱和总计的独立快照；不消费事件或执行I/O。
func (b *SignalBroker) Snapshot() SignalBrokerState {
	if b == nil || b.mu == nil {
		return SignalBrokerState{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return SignalBrokerState{
		OwnerID:        b.id,
		First:          b.first,
		Repeated:       b.repeated,
		Received:       b.received,
		Waiting:        b.waiting,
		Stopped:        b.stopped,
		ReaderFinished: b.readerFinished,
		Failed:         b.failed,
		Closed:         b.closed,
	}
}

// String 业务作用：阻止格式化展开私有信号通道和控制任务状态。
// 参数说明: 无。
// 返回：固定安全摘要。
func (b SignalBroker) String() string {
	return "napp.SignalBroker"
}

// GoString 业务作用：阻止详细格式化展开进程订阅所有权。
// 参数说明: 无。
// 返回：固定安全摘要。
func (b SignalBroker) GoString() string {
	return b.String()
}

// LogValue 业务作用：阻止结构化日志递归读取控制面内部通道。
// 参数说明: 无。
// 返回：固定安全字符串。
func (b SignalBroker) LogValue() slog.Value {
	return slog.StringValue(b.String())
}
