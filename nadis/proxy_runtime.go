package nadis

import (
	"context"
	"crypto/rand"
	"maps"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

// ProxyRoute 是共享组选择批处理器的精确主题和事件。
type ProxyRoute struct {
	Topic string
	Event string
}

// ProxyStartOptions 冻结本组处理器和可选的一次性宿主开放许可。
type ProxyStartOptions struct {
	Handlers   map[ProxyRoute]ProxyHandler
	Activation <-chan struct{}
}

// ProxyCleanup 是实际任务退出后的消费者元数据清理证据。
type ProxyCleanup uint8

const (
	ProxyCleanupSkipped ProxyCleanup = iota
	ProxyCleanupComplete
	ProxyCleanupPending
	ProxyCleanupUnavailable
	ProxyCleanupDeadline
)

// ProxyStopReport 分别保留任务实际退出、协作强停及 PEL 清理证据。
type ProxyStopReport struct {
	Terminated bool
	Forced     bool
	Failed     bool
	Cleanup    ProxyCleanup
}

// ProxyObservation 记录当前本地派发与确认。计数不会代替 Redis 的待确认状态。
type ProxyObservation struct {
	Consumers     int
	Reclaimers    int
	Activated     bool
	Closing       bool
	Fetched       uint64
	Completed     uint64
	ReadFailures  uint64
	AckFailures   uint64
	Acknowledged  uint64
	Reclaimed     uint64
	ReclaimErrors uint64
	Deleted       uint64
	Poisoned      uint64
	DLQWrites     uint64
	DLQFailures   uint64
	ReclaimCursor string
	Stop          ProxyStopReport
}

// RunningProxy 拥有已启动的确切共享组、实际业务和后台退出。
type RunningProxy struct {
	source   redis.UniversalClient
	stream   string
	group    string
	config   ProxyConfig
	handlers map[ProxyRoute]ProxyHandler
	names    []string
	ready    <-chan struct{}
	closing  chan struct{}
	done     chan struct{}
	work     context.Context
	cancel   context.CancelFunc
	workers  sync.WaitGroup
	writers  sync.WaitGroup

	mu           sync.Mutex
	deadline     time.Time
	timer        *time.Timer
	tasksDrained bool
	progress     ProxyObservation
}

// Start 业务作用：一次性启动固定共享组的竞争领取计划，等宿主许可后才收到业务消息。
// 参数说明：
// - options：确切事件目录与可选共享开放频道。省略频道时直接开放。
// 返回：取得后台责任的独立句柄。重复启动或非法处理器目录被拒绝。
func (p *PreparedProxy) Start(options ProxyStartOptions) (*RunningProxy, error) {
	if p == nil || p.source == nil {
		return nil, newErr(KindConfig, "Proxy 需要原准备态")
	}
	handlers := maps.Clone(options.Handlers)
	for route, handler := range handlers {
		if route.Topic == "" || route.Event == "" || !utf8.ValidString(route.Topic) || !utf8.ValidString(route.Event) || handler == nil {
			return nil, newErr(KindConfig, "Proxy 处理器目录无效")
		}
	}
	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return nil, newErr(KindConfig, "Proxy 准备态已经交付")
	}
	p.started = true
	p.mu.Unlock()

	work, cancel := context.WithCancel(context.Background())
	proxy := &RunningProxy{
		source:   p.source,
		stream:   p.stream,
		group:    p.group,
		config:   p.config,
		handlers: handlers,
		names:    make([]string, p.config.Consumers+1),
		ready:    options.Activation,
		closing:  make(chan struct{}),
		done:     make(chan struct{}),
		work:     work,
		cancel:   cancel,
		progress: ProxyObservation{
			Consumers:     p.config.Consumers,
			Reclaimers:    1,
			ReclaimCursor: "0-0",
		},
	}
	for index := range proxy.names {
		proxy.names[index] = "c-" + rand.Text()
	}
	for index, name := range proxy.names {
		proxy.workers.Go(func() {
			proxy.runWorker(name, index == p.config.Consumers)
		})
	}
	go proxy.finish()
	return proxy, nil
}

// Publish 业务作用：在当前共享组仍持有发布权时追加一条标准业务信封。
// 参数说明：
// - ctx：实际编码、选址和派发的调用范围。
// - topic：业务路由主题。
// - event：该主题内的业务事件。
// - data：可编码的 JSON 业务值。
// 返回：完整 Redis 条目 ID；停机先拒绝新的写入，已接纳写入计入原退出责任。
func (p *RunningProxy) Publish(ctx context.Context, topic, event string, data any) (string, error) {
	if p == nil || ctx == nil {
		return "", newErr(KindConfig, "Proxy 发布范围无效")
	}
	p.mu.Lock()
	if p.progress.Closing {
		p.mu.Unlock()
		return "", newErr(KindNotExecuted, "Proxy 已关闭发布")
	}
	// 下线必须等待已接纳发布的实际序列化和 Redis 返回，不能提前释放原依赖。
	p.writers.Add(1)
	p.mu.Unlock()
	defer p.writers.Done()

	call, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(p.work, cancel)
	defer stop()
	return publishProxy(call, p.source, p.stream, topic, event, data, p.config.MaxStreamLen)
}

// Observation 业务作用：读取当前共享组的本地领取和退出证据。
// 参数说明：无。
// 返回：原任务一致快照，不产生 Redis 副作用。
func (p *RunningProxy) Observation() ProxyObservation {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.progress
}

// WithRunning 业务作用：在固定消费者仍完整时执行宿主的同步接流裁决。
// 参数说明：
// - publish：不可阻塞或重入当前组的内存发布动作。
// 返回：原动作结果；组已收口或任一原消费者缺席时拒绝。
func (p *RunningProxy) WithRunning(publish func() error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	// 失去后台责任与应用放行共用短锁，避免部分消费者已退出仍开放。
	if p.progress.Closing || p.progress.Consumers != p.config.Consumers || p.progress.Reclaimers != 1 || p.progress.Stop.Failed {
		return newErr(KindNotExecuted, "Proxy 消费任务已失去权限")
	}
	return publish()
}

// BeginShutdown 业务作用：关闭新发布和后台领取，已接纳的轮次沿原责任排干。
// 参数说明：无。
// 返回：已发出关闭信号，真实工作退出须另行等待。
func (p *RunningProxy) BeginShutdown() {
	p.BeginShutdownUntil(time.Time{})
}

// BeginShutdownUntil 业务作用：按领域和宿主较早的截止点停止共享组，后续只能缩短预算。
// 参数说明：
// - deadline：宿主共同的绝对截止，零值仅使用领域时限。
// 返回：同步关闭新责任，期限耗尽时仅请求已有真实工作取消。
func (p *RunningProxy) BeginShutdownUntil(deadline time.Time) {
	local := time.Now().Add(p.config.DrainDeadline)
	if deadline.IsZero() || local.Before(deadline) {
		deadline = local
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stopLocked(deadline)
}

// stopLocked 业务作用：在持有原准入锁时撤销共享组并安装或缩短协作排干截止。
// 参数说明：
// - deadline：本次已与领域限制比较过的绝对截止。
// 返回：所有新责任已经阻止。旧调用继续由完成责任观察。
func (p *RunningProxy) stopLocked(deadline time.Time) {
	if p.progress.Stop.Terminated {
		return
	}
	if !p.progress.Closing {
		// 先永久收回新发布和领取资格，旧轮次仍可等待有效回执及尝试确认。
		p.progress.Closing = true
		close(p.closing)
	}
	if p.deadline.IsZero() || deadline.Before(p.deadline) {
		p.deadline = deadline
		if p.timer == nil {
			p.timer = time.AfterFunc(time.Until(deadline), p.forceStop)
		} else {
			p.timer.Reset(time.Until(deadline))
		}
	}
}

// forceStop 业务作用：排干达到预算时请求原任务协作终止，保留等待真实退出的义务。
// 参数说明：无。
// 返回：关闭取消范围，未退出的任务会在最终报告中保留强停事实。
func (p *RunningProxy) forceStop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.progress.Stop.Terminated {
		if !p.tasksDrained {
			p.progress.Stop.Forced = true
		}
		// 超时不会终结实际处理器栈。只有原线程真实退出才回收依赖。
		p.cancel()
	}
}

// Wait 业务作用：观察共享组实际退役，等待者超时后可重读同一 owner 的报告。
// 参数说明：
// - ctx：仅限制本次观察的期限。
// 返回：原终态报告或当前观察取消；退出报告中的失败状态独立保留。
func (p *RunningProxy) Wait(ctx context.Context) (ProxyStopReport, error) {
	select {
	case <-p.done:
	case <-ctx.Done():
		select {
		case <-p.done:
		default:
			return p.Observation().Stop, ctx.Err()
		}
	}
	return p.Observation().Stop, nil
}

// Close 业务作用：开始排干并等待共享组实际释放后台与业务责任。
// 参数说明：
// - ctx：限制本次对真实完成的观察。
// 返回：原退出报告或观察被取消的错误。
func (p *RunningProxy) Close(ctx context.Context) (ProxyStopReport, error) {
	p.BeginShutdown()
	return p.Wait(ctx)
}

// runWorker 业务作用：从一次性许可中取得实际领取或回收职责，并在原任务异常后立即收口。
// 参数说明：
// - name：该后台消费者的独立真实 Redis 身份。
// - reclaim：为真时仅扫描远端闲置待确认记录。
// 返回：关闭时正常归还任务。未取得停止信号时退出会标记失败并关闭其它准入。
func (p *RunningProxy) runWorker(name string, reclaim bool) {
	normal := false
	defer func() {
		_ = recover()
		p.mu.Lock()
		defer p.mu.Unlock()
		if reclaim {
			p.progress.Reclaimers--
		} else {
			p.progress.Consumers--
		}
		if !normal || !p.progress.Closing {
			// 任一原后台异常退出都会使本组权威不完整，防止继续对外承诺处理。
			p.progress.Stop.Failed = true
			p.stopLocked(time.Now().Add(p.config.DrainDeadline))
		}
	}()
	if p.activate() {
		if reclaim {
			p.reclaimPending(name)
		} else {
			p.consumeNew(name)
		}
	}
	normal = true
}

// activate 业务作用：在唯一宿主许可到达且当前组仍未关闭时承认后台开始领取。
// 参数说明：无。
// 返回：实际允许进入读取循环时为真。
func (p *RunningProxy) activate() bool {
	if p.ready != nil {
		select {
		case <-p.closing:
			return false
		case <-p.ready:
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.progress.Closing {
		return false
	}
	p.progress.Activated = true
	return true
}

// finish 业务作用：在全部原消费任务和发布实际结束后发布唯一退役报告。
// 参数说明：无。
// 返回：所有责任解除后关闭 done，不能早于任何实际回调。
func (p *RunningProxy) finish() {
	outcome := ProxyCleanupSkipped
	normal := false
	defer func() {
		_ = recover()
		p.mu.Lock()
		defer p.mu.Unlock()
		if !normal {
			// 原清理栈异常时只能确认本地栈已退役，远端消费者的状态仍不确定。
			p.progress.Stop.Failed = true
			outcome = ProxyCleanupUnavailable
		}
		p.progress.Stop.Cleanup = outcome
		p.progress.Stop.Terminated = true
		if p.timer != nil {
			p.timer.Stop()
		}
		p.cancel()
		close(p.done)
	}()
	p.workers.Wait()
	p.writers.Wait()
	p.mu.Lock()
	p.tasksDrained = true
	clean := !p.progress.Stop.Failed && !p.progress.Stop.Forced
	p.mu.Unlock()
	if clean {
		// 仅在实际正常退出后才能检查消费者，强停后保留全部原远端责任。
		outcome = p.cleanupConsumers()
	}
	normal = true
}
