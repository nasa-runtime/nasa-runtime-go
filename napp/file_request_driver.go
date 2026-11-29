package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"nasa/nanacos"
)

// FileConfigRequestDriverOptions 由宿主固定定时刷新与单轮协作预算，配置正文不能改变驱动频率。
type FileConfigRequestDriverOptions struct {
	// Interval 默认30秒，最少10毫秒；首轮及每轮真实结束之后等待完整间隔，不累计错过的周期。
	Interval time.Duration
	// ReloadTimeout 默认30秒，覆盖完整来源、材料准备与旧代等待，不抢占实际I/O、清理或日志。
	ReloadTimeout time.Duration
}

// FileConfigRequestDriverState 描述唯一刷新循环及最近正常返回的结果，不代替请求槽实际生效版本。
type FileConfigRequestDriverState struct {
	OwnerID       uint64
	Attempts      uint64
	InFlight      bool
	StopRequested bool
	Closed        bool
	Failed        bool
	LastAttemptOK bool
	Reason        string
	LastReload    FileConfigRequestReport
}

// FileConfigRequestDriver 拥有一个串行定时循环，借用一个请求重载入口，使用后不可复制。
// 停止驱动不关闭业务读取；入口Close会停止并等待驱动，借入文件根和provider仍由宿主管理。
type FileConfigRequestDriver struct {
	mu             *sync.Mutex
	id             uint64
	reloader       *FileConfigRequestReloader
	options        FileConfigRequestDriverOptions
	ctx            context.Context
	cancel         context.CancelFunc
	done           chan struct{}
	state          FileConfigRequestDriverState
	watch          *nanacos.ConfigBundleWatch
	nacosReadiness ReadinessContributor
	ownedNacosRPC  *nanacos.ConfigRPC
}

// StartFileConfigRequestDriver 业务作用：取得唯一重载借用权，用串行定时刷新发现配置及外部材料的独立变化。
// 参数说明：
// - ctx：驱动初始化及生命周期预算，取消停止新周期但不证明实际读取结束。
// - reloader：已准备好首代请求视图的入口，驱动存活期间手动Reload和第二个驱动拒绝为Busy。
// - options：固定间隔及单轮协作期限，零值采用30秒，负值及过短间隔拒绝。
// 返回：单一循环拥有者，不建立文件观察器或任务队列；初始化失败归还借用权，不关闭当前请求代。
func StartFileConfigRequestDriver(ctx context.Context, reloader *FileConfigRequestReloader, options FileConfigRequestDriverOptions) (*FileConfigRequestDriver, error) {
	return startFileConfigRequestDriver(ctx, reloader, options, false, ReadinessContributor{})
}

// StartNacosConfigRequestDriver 业务作用：从同一应用来源的原生观察者取得完整包，自动发布已验证的请求配置。
// 参数说明：
// - ctx：登记、首组读取及驱动实际寿命。
// - reloader：使用原生 Nacos 来源创建的受管请求入口，由本驱动独占后续刷新。
// - options：固定补拉间隔和应用准备期限，间隔零值为15秒，准备期限零值为30秒。
// 返回：已取得真实订阅的驱动，周期补拉与推送均走原观察者。退出先排干实际读取与订阅再释放请求重载权。
func StartNacosConfigRequestDriver(ctx context.Context, reloader *FileConfigRequestReloader, options FileConfigRequestDriverOptions) (*FileConfigRequestDriver, error) {
	return startFileConfigRequestDriver(ctx, reloader, options, true, ReadinessContributor{})
}

// NacosConfigReadinessPolicy 业务作用：配置中心已首拉成功后，持续报告运行期配置新鲜度并保留末代业务服务。
// 参数说明: 无。
// 返回：首次失败或恢复立即可见，45秒无观察则过期，配置新鲜度独立于整体接流门禁。
func NacosConfigReadinessPolicy() ReadinessPolicy {
	return ReadinessPolicy{
		FailureThreshold:  1,
		RecoveryThreshold: 1,
		StaleAfter:        45 * time.Second,
	}
}

// StartNacosConfigRequestDriverWithReadiness 业务作用：把原生配置观察与应用实际换代结果同步报告给已登记的就绪贡献项。
// 参数说明：
// - ctx：原生订阅、首组读取和驱动寿命。
// - reloader：由原生 Nacos 来源准备的受管请求入口。
// - options：周期补拉和每轮应用期限，默认分别15秒和30秒。
// - readiness：宿主已登记的独立贡献者，建议采用 NacosConfigReadinessPolicy。
// 返回：已取得原生订阅的驱动。首次成功才报告就绪；运行期失败维持末代视图并报告降级。
func StartNacosConfigRequestDriverWithReadiness(ctx context.Context, reloader *FileConfigRequestReloader, options FileConfigRequestDriverOptions, readiness ReadinessContributor) (*FileConfigRequestDriver, error) {
	if readiness.registry == nil || readiness.registry.mu == nil {
		return nil, ErrReadinessObservation
	}
	return startFileConfigRequestDriver(ctx, reloader, options, true, readiness)
}

// startFileConfigRequestDriver 业务作用：先取得同一个应用重载权，再建立定时驱动或借入原生配置观察者。
// 参数说明：
// - ctx：初始化与实际运行的取消和期限。
// - reloader：已经准备首代业务请求的入口。
// - options：宿主冻结的周期和每轮应用预算。
// - native：是否使用同一原生 Nacos 来源的观察者接收完整文件组。
// - readiness：可选配置中心就绪证据写入权，仅供当前原生驱动发布运行期观察。
// 返回：单一重载驱动；初始化失败在归还借用前清理已取得的观察者。
func startFileConfigRequestDriver(ctx context.Context, reloader *FileConfigRequestReloader, options FileConfigRequestDriverOptions, native bool, readiness ReadinessContributor) (result *FileConfigRequestDriver, err error) {
	if ctx == nil || reloader == nil || reloader.requests == nil || options.Interval < 0 || options.ReloadTimeout < 0 {
		observeFileRequestDriver(0, nil, ErrConfigReloadInvalid)
		return nil, ErrConfigReloadInvalid
	}
	if options.Interval == 0 {
		options.Interval = 30 * time.Second
		if native {
			options.Interval = 15 * time.Second
		}
	}
	if options.ReloadTimeout == 0 {
		options.ReloadTimeout = 30 * time.Second
	}
	if options.Interval < 10*time.Millisecond {
		observeFileRequestDriver(0, nil, ErrConfigReloadInvalid)
		return nil, ErrConfigReloadInvalid
	}
	if err := ctx.Err(); err != nil {
		observeFileRequestDriver(0, nil, err)
		return nil, err
	}
	if native && (reloader.source == nil || reloader.source.nacosRPC.Load() == nil) {
		observeFileRequestDriver(0, nil, ErrConfigSourceInvalid)
		return nil, ErrConfigSourceInvalid
	}
	owner, cancel := context.WithCancel(ctx)
	d := &FileConfigRequestDriver{
		mu:             new(sync.Mutex),
		id:             applicationSequence.Add(1),
		reloader:       reloader,
		options:        options,
		ctx:            owner,
		cancel:         cancel,
		done:           make(chan struct{}),
		nacosReadiness: readiness,
	}
	claimed, started := false, false
	defer func() {
		if !started {
			cancel()
			if claimed {
				// 未交付驱动也保持真实初始化和日志责任；释放借用之前不能让替代循环进入。
				d.finishFileRequestDriver(err != nil)
			}
		}
	}()
	reloader.mu.Lock()
	state := reloader.requests.Snapshot()
	switch {
	case reloader.failed || state.Failed:
		err = ErrConfigRequestsFailed
	case reloader.stopped || state.Stopped:
		err = ErrConfigReloadStopped
	case reloader.active || reloader.driver != nil || state.Preparing || state.RetiringVersion != 0:
		err = ErrConfigReloadBusy
	default:
		// 借用权覆盖初始化日志、整个循环与终态日志，不能只覆盖单轮Reload。
		reloader.driver = d
		reloader.driverFailed = false
		claimed = true
	}
	reloader.mu.Unlock()
	if err != nil {
		observeFileRequestDriver(0, nil, err)
		return nil, err
	}
	if native {
		// 只有取得应用独占刷新权的入口才登记远端监听，启动失败不得留下独立责任。
		d.watch, err = reloader.source.WatchNacos(owner)
		if errors.Is(err, nanacos.ErrConfigRPCClosed) && owner.Err() == nil {
			d.watch, err = d.replaceNacosWatch()
		}
		if err != nil {
			observeFileRequestDriver(0, nil, err)
			return nil, err
		}
	}
	observeFileRequestDriver(0, d, nil)
	if err = owner.Err(); err != nil {
		return nil, err
	}
	go d.runFileRequestDriver()
	started = true
	return d, nil
}

// StopAdmission 业务作用：无I/O地停止新周期，并取消正在执行的一轮刷新预算。
// 参数说明: 无。
// 返回：幂等请求停止，真实读取、清理及日志仍由原循环承担，不关闭业务请求准入。
func (d *FileConfigRequestDriver) StopAdmission() {
	if d == nil || d.done == nil {
		return
	}
	d.mu.Lock()
	d.state.StopRequested = true
	d.mu.Unlock()
	d.cancel()
}

// Wait 业务作用：等待唯一驱动及其全部实际读取和终态日志结束，结束之前不归还借用权。
// 参数说明：
// - ctx：当前等待预算，不发起新工作或截断同步输出。
// 返回：正常退出nil，异常或身份耗尽为ErrConfigDriverExited；等待超时可再次观察，真实完成优先。
func (d *FileConfigRequestDriver) Wait(ctx context.Context) error {
	if ctx == nil || d == nil || d.done == nil {
		observeFileRequestDriver(2, nil, ErrConfigReloadInvalid)
		return ErrConfigReloadInvalid
	}
	err := waitConfigRequestCompletion(ctx, d.done, d.fileRequestDriverResult)
	observeFileRequestDriver(2, d, err)
	return err
}

// Shutdown 业务作用：停止定时刷新并等待原循环退出，供宿主单独撤销自动刷新能力。
// 参数说明：
// - ctx：本次等待预算，nil拒绝且不改变状态。
// 返回：沿Wait裁决；业务请求及当前材料仍存活，随后可以手动Reload或重新建立驱动。
func (d *FileConfigRequestDriver) Shutdown(ctx context.Context) error {
	if ctx == nil {
		observeFileRequestDriver(2, d, ErrConfigReloadInvalid)
		return ErrConfigReloadInvalid
	}
	d.StopAdmission()
	return d.Wait(ctx)
}

// Snapshot 业务作用：观察最近刷新结论及真实在途责任，不暴露候选或材料来源。
// 参数说明: 无。
// 返回：独立有限状态，父取消体现停止请求；Closed晚于终态日志和借用权归还。
func (d *FileConfigRequestDriver) Snapshot() FileConfigRequestDriverState {
	if d == nil || d.done == nil {
		return FileConfigRequestDriverState{}
	}
	d.mu.Lock()
	state := d.state
	d.mu.Unlock()
	state.OwnerID = d.id
	state.StopRequested = state.StopRequested || d.ctx.Err() != nil
	return state
}

// fileRequestDriverResult 业务作用：返回已经结束的驱动结论，供本驱动和所属入口等待同一事实。
// 参数说明: 无。
// 返回：异常终态保持固定错误，不复用原错误或panic文本。
func (d *FileConfigRequestDriver) fileRequestDriverResult() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state.Failed {
		return ErrConfigDriverExited
	}
	return nil
}

// String 业务作用：防止格式化展开借入来源、权限和材料身份。
// 参数说明: 无。
// 返回：固定类型名称。
func (d FileConfigRequestDriver) String() string {
	return "napp.FileConfigRequestDriver"
}

// GoString 业务作用：保持详细格式化中的来源保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (d FileConfigRequestDriver) GoString() string {
	return d.String()
}

// LogValue 业务作用：阻止结构化日志递归展开驱动及其借入对象。
// 参数说明: 无。
// 返回：固定类型文本。
func (d FileConfigRequestDriver) LogValue() slog.Value {
	return slog.StringValue(d.String())
}
