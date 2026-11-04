// Package nasched 提供显式注册的 cron、固定频率、固定延迟与一次性任务。
// 调度器在 Start 时校验任务配置；本地触发不提供跨实例唯一执行或持久故障接管。
package nasched

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
)

// ────────────────────────────────────────────────────────────────────────────
// Schedule —— 四种调度方式(Go 用 struct + 接口表达 Rust 的 enum)
// ────────────────────────────────────────────────────────────────────────────
// Rust 用 `enum Schedule { Cron, FixedRate, FixedDelay, OneShot }`。Go 没有带数据的枚举,
// 改用「一个密封接口 + 四个 struct」:接口私有方法 isSchedule() 让外部无法新增变体(等价 Rust
// 的封闭 enum),四个构造函数让调用方写起来清爽。

// Schedule 是四种调度方式的密封接口。只能是 Cron / FixedRate / FixedDelay / OneShot 之一。
type Schedule interface {
	// isSchedule 是密封标记(私有方法),禁止包外实现新变体 —— 等价 Rust 封闭 enum。
	isSchedule()
	// validate 在 Register 时做参数校验(替代 Rust 宏的编译期校验),非法返回 error。
	validate() error
	// describe 返回供日志用的人类可读描述。
	describe() string
}

// Cron —— cron 表达式触发(对照 Rust Schedule::Cron)。
// Expr 为 6 字段含秒的 cron 表达式(秒 分 时 日 月 周),与 Rust 的 tokio-cron-scheduler 对齐;
// 底层用 robfig/cron/v3 的 WithSeconds() 开启 6 字段模式。
// Expr == "-" 表示【显式禁用】,Start 时跳过注册(对照 Rust 的 cron="-")。
// Zone 为触发时区:空 / "UTC" / "GMT" / "Z" → UTC;含 "/" 的 IANA 名(如 "Asia/Shanghai",
// 经 time.LoadLocation,含夏令时规则)→ IANA;其余按固定 offset(如 "+08:00"/"GMT+08:00"/"-0530")。
// 非法 zone 在 Start 时(而非 Register 时立即)报清晰错 —— 对齐 Rust「放运行时给清晰文案」。
type Cron struct {
	Expr string
	Zone string
}

// FixedRate —— 固定频率,按【开始时间】触发,不论任务耗时(对照 Rust Schedule::FixedRate / Spring fixedRate)。
// 两次开始之间间隔 Period。
// InitialDelay:首跑延迟。0 = 立即首跑(对齐 Spring fixedRate 默认);> 0 = 延迟后首跑。
//
//	(Rust 用 Option 区分「未给(一个周期后首跑,旧 every_ms 语义)」与「Some(0) 立即」;
//	 Go 这里统一用 time.Duration,0 即立即首跑 —— 这是 fixed_rate(_ms) 主名的默认语义,
//	 旧别名 every_ms 的「一个周期后首跑」属兼容历史,Go 侧不再保留该歧义。)
//
// 重叠:周期 < 任务耗时时,每拍各起独立 goroutine,多次执行会并发重叠(慢任务不拖慢周期)。
// MaxInFlight:过载保护并发上限。0 = 不限(允许无限重叠);n > 0 = 在飞数已达 n 则【跳过本拍】。
//
//	MaxInFlight == 1 即「上次没跑完就跳过」(对应 Rust 的 skip_if_running)。
type FixedRate struct {
	Period       time.Duration
	InitialDelay time.Duration // 0 = 立即首跑
	MaxInFlight  int           // 0 = 不限;n>0 = 在飞达 n 跳过本拍
}

// FixedDelay —— 固定延迟,上次【完成】后再等 Delay 跑下次(对照 Rust Schedule::FixedDelay / Spring fixedDelay)。
// 串行执行,永不重叠。
// InitialDelay:首跑延迟。0 = 立即首跑;> 0 = 延迟后首跑。
type FixedDelay struct {
	Delay        time.Duration
	InitialDelay time.Duration // 0 = 立即首跑
}

// OneShot —— 一次性,启动后等 Delay 跑【一次】(对照 Rust Schedule::OneShot)。
type OneShot struct {
	Delay time.Duration
}

func (Cron) isSchedule()       {}
func (FixedRate) isSchedule()  {}
func (FixedDelay) isSchedule() {}
func (OneShot) isSchedule()    {}

// ── validate:把 Rust 宏的编译期校验降级为运行时校验 ──

func (c Cron) validate() error {
	if c.Expr == "" {
		return fmt.Errorf("cron 表达式不能为空(禁用请用 \"-\")")
	}
	// zone 合法性留到 Start 时随 loadLocation 一并校验(对齐 Rust「放运行时给清晰文案」),
	// 这里不预先解析,避免 Register 与 Start 两处重复维护解析逻辑。
	return nil
}

func (r FixedRate) validate() error {
	if r.Period <= 0 {
		return fmt.Errorf("fixedRate 的 Period 必须 > 0(为 0 会导致 ticker panic)")
	}
	if r.InitialDelay < 0 {
		return fmt.Errorf("fixedRate 的 InitialDelay 不能为负")
	}
	if r.MaxInFlight < 0 {
		return fmt.Errorf("fixedRate 的 MaxInFlight 不能为负(0=不限,n>0=上限)")
	}
	return nil
}

func (d FixedDelay) validate() error {
	if d.Delay <= 0 {
		return fmt.Errorf("fixedDelay 的 Delay 必须 > 0")
	}
	if d.InitialDelay < 0 {
		return fmt.Errorf("fixedDelay 的 InitialDelay 不能为负")
	}
	return nil
}

func (o OneShot) validate() error {
	if o.Delay < 0 {
		return fmt.Errorf("oneShot 的 Delay 不能为负")
	}
	return nil
}

func (c Cron) describe() string {
	if c.Zone == "" {
		return fmt.Sprintf("cron=%q", c.Expr)
	}
	return fmt.Sprintf("cron=%q, zone=%q", c.Expr, c.Zone)
}
func (r FixedRate) describe() string {
	s := fmt.Sprintf("fixedRate 每 %v", r.Period)
	if r.InitialDelay > 0 {
		s += fmt.Sprintf(", 首跑延迟 %v", r.InitialDelay)
	} else {
		s += ", 立即首跑"
	}
	if r.MaxInFlight > 0 {
		s += fmt.Sprintf(", 最多 %d 并发", r.MaxInFlight)
	}
	return s
}
func (d FixedDelay) describe() string {
	if d.InitialDelay > 0 {
		return fmt.Sprintf("fixedDelay 完成后等 %v 再跑, 首跑延迟 %v", d.Delay, d.InitialDelay)
	}
	return fmt.Sprintf("fixedDelay 完成后等 %v 再跑, 立即首跑", d.Delay)
}
func (o OneShot) describe() string {
	return fmt.Sprintf("oneShot 启动后 %v 跑一次", o.Delay)
}

// ────────────────────────────────────────────────────────────────────────────
// 任务注册表(替代 Rust linkme 的 distributed_slice SCHEDULED_TASKS)
// ────────────────────────────────────────────────────────────────────────────

// Task 是任务签名:无参、返回 error(对照 Rust 的 ScheduledOutput —— 返 err 打 slog.Error 日志,
// 不静默吞)。无参对齐 Rust #[scheduled] 的「零参 async fn」约束;要传依赖请用闭包捕获。
type Task func() error

// registered 是一个已注册任务项(对照 Rust 的 ScheduledTask)。
type registered struct {
	name     string
	schedule Schedule
	task     Task
}

// 全局注册表 + 启动状态。用一把锁保护注册表与调度器句柄;STARTED 用 atomic.Bool 做幂等启动标记。
var (
	mu       sync.Mutex
	tasks    []registered
	started  atomic.Bool // 启动幂等标记(对照 Rust 的 STARTED)
	cancelFn context.CancelFunc
	wg       sync.WaitGroup // 等所有 non-cron 后台循环退出
	cr       *cron.Cron     // cron 调度器(对照 Rust 存进 static 的 JobScheduler)
)

// Register 注册一个定时任务(替代 Rust 的 #[scheduled] + linkme 自动收集)。
//
// #[scheduled] 宏的编译期参数解析(duration 单位换算、三类触发源互斥校验、各值 > 0)在 Go 里
// 降级为这里的【运行时校验】:schedule.validate() 失败、name 空、task 为 nil、重名,均返回 error。
//
// 启动后(Start 已调用)再 Register 会返回 error —— 任务集在启动时固定,避免半启动竞态。
//
// 可选自注册模式:在任务所在包写 `func init() { _ = nasched.Register(...) }`,main 里
// `_ "xxx/jobs"` import 触发。但顺序不可控,推荐仍在 main 集中显式 Register。
func Register(name string, schedule Schedule, task Task) error {
	if name == "" {
		return fmt.Errorf("scheduling: 任务名不能为空")
	}
	if schedule == nil {
		return fmt.Errorf("scheduling: 任务 %q 的 schedule 为 nil", name)
	}
	if task == nil {
		return fmt.Errorf("scheduling: 任务 %q 的 task 为 nil", name)
	}
	if err := schedule.validate(); err != nil {
		return fmt.Errorf("scheduling: 任务 %q 参数非法: %w", name, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if started.Load() {
		return fmt.Errorf("scheduling: 已 Start,不能再 Register 任务 %q(任务集启动时固定)", name)
	}
	for _, t := range tasks {
		if t.name == name {
			return fmt.Errorf("scheduling: 任务名 %q 重复注册", name)
		}
	}
	tasks = append(tasks, registered{name: name, schedule: schedule, task: task})
	return nil
}

// ────────────────────────────────────────────────────────────────────────────
// Start / Shutdown —— 启动与优雅停机
// ────────────────────────────────────────────────────────────────────────────

// Start 启动所有已注册任务(替代 Rust 的 #[EnableScheduling] / start_scheduled)。
//
// 幂等:重复调用直接返回 nil(用 atomic.Bool 保证,对照 Rust 的 STARTED)。
//
// 两阶段启动(防半启动,对照 Rust 的「先做全部可失败步骤,全成功后才 spawn」):
//
//	阶段 1:遍历任务,cron 类全部解析 zone + AddFunc 到 cron 调度器(可失败)。任一失败立即返回 error,
//	        此时尚未启动任何后台循环、未 cr.Start(),不会残留半启动状态。
//	阶段 2:全部 cron 注册成功后,cr.Start() + 为 non-cron 任务各起后台 goroutine。
//
// ctx 取消(或 Shutdown)→ 所有任务循环退出 + cron 停止。
func Start(ctx context.Context) error {
	mu.Lock()
	defer mu.Unlock()

	// 幂等:已启动直接返回(CompareAndSwap 保证并发下只有一个真正启动)。
	if !started.CompareAndSwap(false, true) {
		return nil
	}

	runCtx, cancel := context.WithCancel(ctx)

	// ── 阶段 1:校验 + 建 cron job(可失败,失败时尚未启动任何东西)──
	var cronTasks, nonCronTasks []registered
	var newCron *cron.Cron
	enabled, disabled := 0, 0

	for _, t := range tasks {
		c, isCron := t.schedule.(Cron)
		if !isCron {
			nonCronTasks = append(nonCronTasks, t)
			enabled++
			continue
		}
		// cron="-" 显式禁用,跳过注册(对照 Rust)。
		if c.Expr == "-" {
			slog.Info("[scheduling] cron 任务已禁用(cron=\"-\")", "name", t.name)
			disabled++
			continue
		}
		// 惰性建调度器:仅当确有 cron 任务才建。zone 决定 Location。
		if newCron == nil {
			loc, err := loadLocation(c.Zone)
			if err != nil {
				cancel()
				started.Store(false) // 复位,允许重试(对照 Rust 失败不污染启动状态)
				return fmt.Errorf("scheduling: 任务 %q 的 cron zone 非法: %w", t.name, err)
			}
			// WithSeconds:开启 6 字段(含秒)cron 解析,对齐 Rust;WithLocation:触发时区。
			newCron = cron.New(cron.WithSeconds(), cron.WithLocation(loc))
		} else {
			// 已有调度器时,后续 cron 任务的 zone 必须与首个一致 —— robfig/cron 一个 Cron 实例
			// 只有一个 Location。Rust 每个 job 可独立 zone;Go 这里约束为同一调度器单时区,
			// 不同 zone 需要拆多个调度器(当前实现不支持,显式报错而非静默用错时区)。
			loc, err := loadLocation(c.Zone)
			if err != nil {
				cancel()
				started.Store(false)
				return fmt.Errorf("scheduling: 任务 %q 的 cron zone 非法: %w", t.name, err)
			}
			if loc.String() != newCron.Location().String() {
				cancel()
				started.Store(false)
				return fmt.Errorf("scheduling: 任务 %q 的 cron zone %q 与已注册的 %q 不一致"+
					"(单调度器仅支持一个时区,请统一 zone)", t.name, loc.String(), newCron.Location().String())
			}
		}
		// AddFunc:robfig/cron 的注册入口,返回 (EntryID, error)。表达式非法在此报错。
		t := t // 捕获循环变量(Go 1.22+ 已无此坑,保留以兼容更早语义,亦更清晰)
		if _, err := newCron.AddFunc(c.Expr, func() {
			// 每次触发在 runOnce 内带 panic 隔离 + error 日志(见下)。
			runOnce(t.name, t.task)
		}); err != nil {
			cancel()
			started.Store(false)
			return fmt.Errorf("scheduling: 任务 %q 的 cron 表达式 %q 非法: %w", t.name, c.Expr, err)
		}
		cronTasks = append(cronTasks, t)
		slog.Info("[scheduling] 注册 cron 任务", "name", t.name, "schedule", c.describe())
	}

	// ── 阶段 2:全部成功后才真正启动(不可失败,无半启动)──
	cancelFn = cancel
	cr = newCron
	if cr != nil {
		cr.Start() // 启动 cron 后台 tick(非阻塞)
	}
	for _, t := range nonCronTasks {
		slog.Info("[scheduling] 注册任务", "name", t.name, "schedule", t.schedule.describe())
		wg.Add(1)
		go runLoop(runCtx, t) // 每个 non-cron 任务一个后台循环 goroutine
	}

	slog.Info("[scheduling] 已启动",
		"total", len(tasks), "enabled", enabled, "cron", len(cronTasks), "disabled", disabled)
	return nil
}

// Shutdown 优雅停机(替代 Rust 的 shutdown_scheduled):
//  1. cancel context → 所有 non-cron 后台循环收到取消信号后退出;
//  2. wg.Wait() 等所有循环真正退出;
//  3. cron.Stop() 停掉 cron 调度器,并 <-ctx.Done() 等其内部 in-flight 的 job 跑完。
//
// 之后复位启动状态,可再次 Start 重启(对照 Rust 复位 STARTED)。
// 重复 Shutdown / 未 Start 时调用都安全(幂等)。
func Shutdown() {
	mu.Lock()
	defer mu.Unlock()
	if !started.Load() {
		return // 未启动,幂等返回
	}
	if cancelFn != nil {
		cancelFn() // 1. 通知所有后台循环退出
	}
	wg.Wait() // 2. 等 non-cron 循环全部退出
	if cr != nil {
		// 3. Stop() 返回一个 context,其 Done 在所有正在运行的 cron job 完成后关闭。
		stopCtx := cr.Stop()
		<-stopCtx.Done()
		cr = nil
	}
	cancelFn = nil
	started.Store(false) // 复位,允许重启
	slog.Info("[scheduling] 已停机(所有任务循环已退出,cron 调度器已停止)")
}

// Reset 清空注册表(仅供测试在用例间复位全局状态;生产代码无需调用)。
// 必须在 Shutdown 之后调用。
func Reset() {
	mu.Lock()
	defer mu.Unlock()
	tasks = nil
}

// ────────────────────────────────────────────────────────────────────────────
// 执行原语:panic 隔离 + 后台循环
// ────────────────────────────────────────────────────────────────────────────

// runOnce 执行任务【一次】,带 panic 隔离(对照 Rust 的 JoinSet + log_join):
// defer recover() 把单次 panic 收住并打 error 日志,只损失这一次执行,绝不打掉调度器/后台循环
// (否则一次 panic 后该任务的后续周期会永久停摆)。任务返回 error 时打 error 日志(对照 ScheduledOutput)。
func runOnce(name string, task Task) {
	defer func() {
		if r := recover(); r != nil {
			// 一次 panic 只损失这次执行,不影响后续调度。打印堆栈便于定位。
			slog.Error("[scheduling] 任务执行 panic", "name", name, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	if err := task(); err != nil {
		slog.Error("[scheduling] 任务执行失败", "name", name, "err", err)
	}
}

// runLoop 是 non-cron 任务(FixedRate / FixedDelay / OneShot)的后台驱动循环。
// 收到 ctx.Done() 即退出;退出时 wg.Done()(供 Shutdown 等待)。
func runLoop(ctx context.Context, t registered) {
	defer wg.Done()
	switch s := t.schedule.(type) {
	case FixedRate:
		runFixedRate(ctx, t.name, t.task, s)
	case FixedDelay:
		runFixedDelay(ctx, t.name, t.task, s)
	case OneShot:
		runOneShot(ctx, t.name, t.task, s)
	default:
		// cron 走 robfig/cron,不会进这里。
		slog.Error("[scheduling] 内部错误:non-cron 循环收到未知调度", "name", t.name)
	}
}

// runFixedRate —— 固定频率:按【开始时间】触发,慢任务不拖慢周期,可重叠。
//
//   - 首跑:InitialDelay==0 立即首跑(对齐 Spring fixedRate);否则延迟后首跑。
//   - 之后用 time.Ticker 按 Period 触发(ticker 按墙钟周期触发,不受任务耗时影响 = fixedRate 语义)。
//   - 每拍把任务起【独立 goroutine】(故慢任务不阻塞下一拍 = 允许重叠)。
//   - 过载保护 MaxInFlight:用 atomic 计数在飞数,达上限则【跳过本拍】(MaxInFlight==1 ≡ skip_if_running)。
//
// in-flight 的执行 goroutine 也登记进 wg,保证 Shutdown 会等它们跑完(优雅)。
func runFixedRate(ctx context.Context, name string, task Task, s FixedRate) {
	// fire 起一次执行:登记 wg + 计数 inflight,跑完递减。
	var inflight atomic.Int64
	fire := func() {
		// 过载保护:在飞数已达上限则跳过本拍(MaxInFlight==0 表示不限)。
		if s.MaxInFlight > 0 && inflight.Load() >= int64(s.MaxInFlight) {
			slog.Warn("[scheduling] 在飞数已达上限,跳过本拍",
				"name", name, "inflight", inflight.Load(), "max", s.MaxInFlight)
			return
		}
		inflight.Add(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer inflight.Add(-1)
			runOnce(name, task)
		}()
	}

	// 首跑延迟:InitialDelay==0 立即首跑,否则等 InitialDelay(期间可被取消)。
	if s.InitialDelay > 0 {
		t := time.NewTimer(s.InitialDelay)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
	// 检查是否已被取消(InitialDelay==0 时上面没等,这里兜一道),否则立即首跑。
	select {
	case <-ctx.Done():
		return
	default:
		fire()
	}

	// 之后按 Period 周期触发。
	ticker := time.NewTicker(s.Period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fire()
		}
	}
}

// runFixedDelay —— 固定延迟:上次【完成】后再等 Delay 跑下次,串行不重叠。
//
//	loop:run(等其完成)→ sleep(Delay)→ run ...(对照 Rust 的 run().await 再 sleep)。
//	因为同步等任务完成后才进入下一轮,天然串行、不重叠,无需过载保护。
func runFixedDelay(ctx context.Context, name string, task Task, s FixedDelay) {
	// 首跑延迟。
	if s.InitialDelay > 0 {
		t := time.NewTimer(s.InitialDelay)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
	var t *time.Timer
	defer func() {
		if t != nil {
			t.Stop()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		runOnce(name, task) // 同步跑完这一次(panic 隔离),再等 Delay —— 串行语义
		if t == nil {
			t = time.NewTimer(s.Delay)
		} else {
			if !t.Stop() {
				select {
				case <-t.C:
				default:
				}
			}
			t.Reset(s.Delay)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// runOneShot —— 一次性:等 Delay 后跑【一次】(对照 Rust 的 OneShot)。期间可被取消。
func runOneShot(ctx context.Context, name string, task Task, s OneShot) {
	if s.Delay > 0 {
		t := time.NewTimer(s.Delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
	select {
	case <-ctx.Done():
		return
	default:
		runOnce(name, task)
	}
}

// ────────────────────────────────────────────────────────────────────────────
// zone 解析(对照 Rust 的 build_cron_job + parse_fixed_offset)
// ────────────────────────────────────────────────────────────────────────────

// loadLocation 把 cron zone 字符串解析成 *time.Location:
//   - 空 / "UTC" / "GMT" / "Z"(大小写不限)→ UTC;
//   - 含 "/" 的 IANA 名(如 "Asia/Shanghai",含夏令时规则)→ time.LoadLocation;
//   - 其余按固定 offset(如 "+08:00" / "GMT+08:00" / "-0530" / "+8")→ time.FixedZone。
//
// 无法解析返回清晰 error(对照 Rust 把 zone 解析放运行时给清晰文案)。
func loadLocation(zone string) (*time.Location, error) {
	z := trimSpace(zone)
	if z == "" || equalFold(z, "UTC") || equalFold(z, "GMT") || z == "Z" {
		return time.UTC, nil
	}
	if containsSlash(z) {
		// IANA 名:含夏令时规则,交给 time.LoadLocation(读 tzdata)。
		loc, err := time.LoadLocation(z)
		if err != nil {
			return nil, fmt.Errorf("未知 cron zone(IANA 名)%q: %w", z, err)
		}
		return loc, nil
	}
	// 固定 offset:如 +08:00 / GMT+08:00 / -0530 / +8。
	secs, ok := parseFixedOffset(z)
	if !ok {
		return nil, fmt.Errorf("非法 cron zone %q"+
			"(用 UTC / IANA 名如 \"Asia/Shanghai\" / 固定 offset 如 \"+08:00\"、\"GMT+08:00\")", z)
	}
	return time.FixedZone(z, secs), nil
}

// parseFixedOffset 解析固定 offset 字符串为东偏秒数(对照 Rust 的 parse_fixed_offset)。
// 容忍:+08:00 / +0800 / +8 / -05:30,以及带 GMT/UTC 前缀的 GMT+08:00 / UTC+8。
// 仅 GMT/UTC(无数字)= 0 偏移。返回 (秒数, 是否成功)。
func parseFixedOffset(s string) (int, bool) {
	body := s
	for _, p := range []string{"GMT", "gmt", "UTC", "utc"} {
		if len(body) >= len(p) && body[:len(p)] == p {
			body = body[len(p):]
			break
		}
	}
	body = trimSpace(body)
	if body == "" {
		return 0, true // 裸 GMT/UTC
	}
	var sign int
	switch body[0] {
	case '+':
		sign = 1
	case '-':
		sign = -1
	default:
		return 0, false
	}
	rest := body[1:]
	var h, m int
	var ok bool
	if i := indexByte(rest, ':'); i >= 0 {
		// "HH:MM"
		if h, ok = atoi(rest[:i]); !ok {
			return 0, false
		}
		if m, ok = atoi(rest[i+1:]); !ok {
			return 0, false
		}
	} else if len(rest) > 2 {
		// "HHMM"
		if h, ok = atoi(rest[:len(rest)-2]); !ok {
			return 0, false
		}
		if m, ok = atoi(rest[len(rest)-2:]); !ok {
			return 0, false
		}
	} else {
		// "H" / "HH"
		if h, ok = atoi(rest); !ok {
			return 0, false
		}
		m = 0
	}
	if h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, false
	}
	return sign * (h*3600 + m*60), true
}

// ── 小工具(避免为这几处零碎逻辑额外 import strings/strconv,保持依赖最小)──

func trimSpace(s string) string {
	i, j := 0, len(s)
	for i < j && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	for j > i && (s[j-1] == ' ' || s[j-1] == '\t') {
		j--
	}
	return s[i:j]
}

func equalFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if 'A' <= ca && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func containsSlash(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == '/' {
			return true
		}
	}
	return false
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}

// atoi 解析非负十进制整数,空串或含非数字字符即失败。
func atoi(s string) (int, bool) {
	if s == "" {
		return 0, false
	}
	n := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, true
}
