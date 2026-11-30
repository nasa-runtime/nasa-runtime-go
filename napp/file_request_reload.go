package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"nasa/naml"
	"nasa/nasecret"
)

// FileConfigRequestOptions 固定受管请求的每代额度和脱敏配置的业务校验，不授予新的材料来源权限。
type FileConfigRequestOptions struct {
	Requests nasecret.SnapshotOwnerOptions
	// Validate 在材料解析后、请求发布前校验脱敏配置；只校验，不安装资源或改变当前业务状态。
	Validate func(context.Context, *naml.Resolution) error
}

// FileConfigRequestStartupResources 声明必须随应用重启才能改变的命名资源及其同代材料。
type FileConfigRequestStartupResources struct {
	SocketClients      *SocketClientsPlan
	SchemaRegistries   *SchemaRegistriesPlan
	RESTClients        *RESTClientsPlan
	AuditSinks         *AuditSinksPlan
	IdempotencyStores  *IdempotencyStoresPlan
	ObjectStores       *ObjectStoresPlan
	GroupedCaches      *GroupedCachesPlan
	MapperCache        *MapperCachePlan
	Hystrix            *HystrixPlan
	HTTPGovernance     *HTTPGovernancePlan
	HTTPServer         *HTTPServerPlan
	RedisLeaders       *RedisLeadersPlan
	RedisSubscriptions *RedisSubscriptionsPlan
	RedisPipelines     *RedisPipelinesPlan
	RedisStreams       *RedisStreamsPlan
	RedisProxies       *RedisProxiesPlan
	RedisSnowflakes    *RedisSnowflakesPlan
	Telemetry          *TelemetryPlan
	Scheduling         *SchedulingPlan

	DiscoveryEligibility *DiscoveryEligibilityPlan
}

// FileConfigRequestReloader 将固定文件来源和材料解析连接到唯一受管请求发布槽。
// 使用后不可复制；借入的文件根、source和provider必须覆盖实际Reload、Use及Close责任。
// 连接池和材料随请求读取视图发布，应用资源通过显式初始化器登记。该入口不驱动原 ConfigStore 或创建后台轮询。
type FileConfigRequestReloader struct {
	mu             *sync.Mutex
	source         *FileConfigSource
	resolver       ConfigSecretResolver
	options        FileConfigRequestOptions
	fixedResources []*fixedResourceReloadGuard
	requests       *ConfigRequestStore
	identity       fileRequestIdentity
	active         bool
	stopped        bool
	failed         bool
	done           chan struct{}
	cancel         context.CancelFunc
	driver         *FileConfigRequestDriver
	driverFailed   bool
}

type fileRequestIdentity struct {
	config  [32]byte
	secrets [32]byte
}

// FileConfigRequestState 描述来源重载责任和同代请求状态，不含路径、材料身份、摘要或配置正文。
type FileConfigRequestState struct {
	Requests ConfigRequestState
	// DriverID 在定时驱动初始化至终态日志完成期间保持非零，直接Reload此时拒绝为Busy。
	DriverID uint64
	// DriverFailed 保留最近驱动的异常终态；新的驱动成功取得借用权后重新观察。
	DriverFailed bool
	Reloading    bool
	Stopped      bool
	Failed       bool
	// Closed 只表示准备调用退出且私有材料与 HTTPS 池退役，Close 还等待同步观测结束。
	Closed bool
}

// FileConfigRequestReport 将来源观察与请求发布分开；材料独立变化可以发布新代而不推进来源观察。
type FileConfigRequestReport struct {
	ObservationRevision uint64
	Version             uint64
	Changed             bool
	RetirementComplete  bool
}

// NewFileConfigRequestReloader 业务作用：从固定来源准备首代脱敏配置与材料，为业务建立独立的受管读取及重载入口。
// 参数说明：
// - ctx：来源复验、声明解析、材料准备和交付前的取消与期限，不抢占实际读取或日志。
// - source：已冻结来源权威的实例，调用期间与之后保持句柄稳定。
// - initial：同一来源交付的完整候选，全部确定JSON最多1MiB；仍由宿主管理原候选字符串。
// - resolver：宿主已固定活动ID及确切权限的准备器，复制其不可变句柄，不自动选择声明或建立provider。
// - options：请求额度和可选的脱敏结构校验；普通配置及材料变化均可产生新代。
// 返回：绑定首代材料与 HTTPS 池的独立入口，初始目标状态为空；失败关闭未交付资源，不接管来源或 provider。
func NewFileConfigRequestReloader(ctx context.Context, source *FileConfigSource, initial *FileConfigCandidate, resolver *ConfigSecretResolver, options FileConfigRequestOptions) (*FileConfigRequestReloader, error) {
	return newFileConfigRequestReloader(ctx, source, initial, resolver, options, FileConfigRequestStartupResources{})
}

// NewFileConfigRequestReloaderWithSocketClients 业务作用：在受管请求换代前保留启动出站客户端的定义及实际凭据合同。
// 参数说明：
// - ctx：初代来源、材料授权及证据准备的期限。
// - source：与 initial 对应的固定文件来源。
// - initial：本次请求目录的启动文件候选。
// - resolver：已明确授权活动身份和读取来源的材料解析器。
// - options：请求额度和脱敏结构校验。
// - clients：实际供启动使用、已绑定同代材料的出站计划。
// 返回：请求换代入口；候选改变整个出站段或活动出站凭据时返回 ErrConfigReloadRestartRequired，并保留原代。
func NewFileConfigRequestReloaderWithSocketClients(ctx context.Context, source *FileConfigSource, initial *FileConfigCandidate, resolver *ConfigSecretResolver, options FileConfigRequestOptions, clients *SocketClientsPlan) (*FileConfigRequestReloader, error) {
	if clients == nil {
		return nil, ErrSocketClientPlan
	}
	return newFileConfigRequestReloader(ctx, source, initial, resolver, options, FileConfigRequestStartupResources{SocketClients: clients})
}

// NewFileConfigRequestReloaderWithStartupResources 业务作用：保护应用固定启动资源及其实际使用的材料。
// 参数说明：
// - ctx：来源、材料授权及初始证据的共同期限。
// - source：与 initial 对应的固定文件来源。
// - initial：这个请求目录接收的原启动文件候选。
// - resolver：已经授权活动身份及其固定来源的解析器。
// - options：请求额度及脱敏校验。
// - resources：实际应用使用的配置计划；每项都使用其已经绑定的原同代材料。
// 返回：受管请求换代入口。固定声明、材料身份或真实内容不一致均要求重启，保留原请求视图和来源观察。
func NewFileConfigRequestReloaderWithStartupResources(ctx context.Context, source *FileConfigSource, initial *FileConfigCandidate, resolver *ConfigSecretResolver,
	options FileConfigRequestOptions, resources FileConfigRequestStartupResources) (*FileConfigRequestReloader, error) {
	return newFileConfigRequestReloader(ctx, source, initial, resolver, options, resources)
}

// newFileConfigRequestReloader 业务作用：初始化私有候选与发布槽，并在来源可观察前取得全部固定资源证据。
// 参数说明：
// - ctx：同一启动预算。
// - source：借入的固定文件来源。
// - initial：该来源交付的启动候选。
// - resolver：冻结材料权限的解析器。
// - options：原请求槽额度与脱敏校验。
// - resources：可选的启动资源和原同代材料权限。
// 返回：已成功发布初代的请求重载器；未交付的材料和发布槽仍由本构造清理。
func newFileConfigRequestReloader(ctx context.Context, source *FileConfigSource, initial *FileConfigCandidate, resolver *ConfigSecretResolver, options FileConfigRequestOptions, resources FileConfigRequestStartupResources) (result *FileConfigRequestReloader, err error) {
	var owned *FileConfigRequestReloader
	normal, delivered := false, false
	defer func() {
		defer func() {
			if !delivered && owned != nil && owned.requests != nil {
				// 尚未交付的请求槽没有外部使用者，构造观测异常也不能遗失材料退役责任。
				owned.requests.Close(context.Background())
			}
		}()
		observeFileRequests(0, FileConfigRequestReport{}, normal, err)
		delivered = normal && err == nil
	}()
	if ctx == nil || source == nil || source.loader == nil || initial == nil || initial.source != source || initial.config == nil || resolver == nil || resolver.bytes <= 0 {
		normal = true
		return nil, ErrConfigReloadInvalid
	}
	limits := options.Requests
	if limits.Bytes < 0 || limits.Bytes > nasecret.MaxSnapshotBytes || limits.Uses < 0 || limits.Uses > 256 || limits.Copies < 0 || limits.Copies > 256 {
		normal = true
		return nil, ErrConfigReloadInvalid
	}
	owned = &FileConfigRequestReloader{
		mu:       new(sync.Mutex),
		source:   source,
		resolver: *resolver,
		options:  options,
	}
	owned.fixedResources, err = freezeFileRequestStartupResources(ctx, resources)
	if err != nil {
		normal = true
		return nil, err
	}
	observation := source.Observation()
	view, material, identity, err := owned.prepareFileRequests(ctx, initial, 1)
	if err != nil {
		normal = true
		return nil, err
	}
	defer func() {
		completed := normal
		normal = false
		material.Destroy()
		normal = completed
	}()
	owned.requests, err = NewConfigRequestStore(ctx, view, options.Requests)
	if err != nil {
		normal = true
		return nil, err
	}
	// 完整材料复制及业务校验之后才接受来源；两次读取之间的文件变化不能成为首代请求视图。
	if _, _, err = source.AcceptObservation(ctx, initial, observation.Revision); err != nil {
		normal = true
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	owned.identity = identity
	normal = true
	return owned, nil
}

// Use 业务作用：从当前已发布的完整代际执行一次配置与材料读取，期间换代不改变该请求的历史视图。
// 参数说明：
// - ctx：实际请求及材料复制预算。
// - action：同步业务回调，必须等待自身启动的子操作；材料资格随作用域退出撤销。
// 返回：沿受管请求槽的容量、关闭和业务结果语义，回调错误或异常不自动停止整个只读入口。
func (r *FileConfigRequestReloader) Use(ctx context.Context, action func(*ConfigReadView) error) error {
	if r == nil || r.requests == nil {
		return (*ConfigRequestStore)(nil).Use(ctx, action)
	}
	return r.requests.Use(ctx, action)
}

// Snapshot 业务作用：同时观察真实材料责任及文件重载是否仍在进行，不等待来源或日志。
// 参数说明: 无。
// 返回：有限状态；请求版本取实际发布槽，即使发布后日志异常仍保留已经生效的代号。
func (r *FileConfigRequestReloader) Snapshot() FileConfigRequestState {
	if r == nil || r.requests == nil {
		return FileConfigRequestState{
			Requests: (*ConfigRequestStore)(nil).Snapshot(),
			Stopped:  true,
			Closed:   true,
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	requests := r.requests.Snapshot()
	var driverID uint64
	if r.driver != nil {
		driverID = r.driver.id
	}
	return FileConfigRequestState{
		Requests:     requests,
		DriverID:     driverID,
		DriverFailed: r.driverFailed,
		Reloading:    r.active,
		Stopped:      r.stopped || requests.Stopped,
		Failed:       r.failed || requests.Failed,
		Closed:       r.stopped && !r.active && r.driver == nil && requests.Closed,
	}
}

// Close 业务作用：停止定时驱动、来源重载和新请求，取消来源预算，并等待实际驱动、准备、请求、材料及日志退出。
// 参数说明：
// - ctx：本次等待预算，超时不放弃准备者或最后请求的清理责任；不得在自身Use内无限等待。
// 返回：所有实际责任结束才成功；入口保护或最近驱动异常保持固定失败，不关闭借入的文件根、来源或provider集合。
func (r *FileConfigRequestReloader) Close(ctx context.Context) (err error) {
	normal := false
	defer func() {
		observeFileRequests(2, FileConfigRequestReport{}, normal, err)
	}()
	if ctx == nil || r == nil || r.requests == nil {
		normal = true
		return ErrConfigReloadInvalid
	}
	r.mu.Lock()
	// 同时撤销后续重载并取得当前真实调用的通知，不能让取消后的等待者启动替代读取。
	r.stopped = true
	done, cancel, driver := r.done, r.cancel, r.driver
	r.mu.Unlock()
	if driver != nil {
		driver.StopAdmission()
	}
	if cancel != nil {
		cancel()
	}
	closeErr := r.requests.Close(ctx)
	if done != nil {
		err = waitConfigRequestCompletion(ctx, done, func() error {
			return nil
		})
	}
	if driver != nil {
		driverErr := waitConfigRequestCompletion(ctx, driver.done, driver.fileRequestDriverResult)
		err = errors.Join(err, driverErr)
	}
	state := r.Snapshot()
	if state.Failed {
		err = errors.Join(err, ErrConfigRequestsFailed)
	}
	if state.DriverFailed {
		err = errors.Join(err, ErrConfigDriverExited)
	}
	normal = true
	return errors.Join(err, closeErr)
}

// protectFileRequests 业务作用：对准备或发布异常先永久关闭新动作资格，再保留原材料和真实清理责任。
// 参数说明: 无。
// 返回：后续只允许已经受理请求结束及显式Close，不把异常期间的候选当作可继续使用的比较基线。
func (r *FileConfigRequestReloader) protectFileRequests() {
	r.mu.Lock()
	r.stopped = true
	r.failed = true
	r.mu.Unlock()
	r.requests.state.protectRequests()
}

// String 业务作用：避免格式化暴露来源、权限、配置和材料摘要。
// 参数说明: 无。
// 返回：固定类型名称。
func (r FileConfigRequestReloader) String() string {
	return "napp.FileConfigRequestReloader"
}

// GoString 业务作用：保持详细格式化中的私有配置保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (r FileConfigRequestReloader) GoString() string {
	return r.String()
}

// LogValue 业务作用：阻止结构化日志递归展开来源和材料身份。
// 参数说明: 无。
// 返回：固定类型文本。
func (r FileConfigRequestReloader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
