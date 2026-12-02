package nadisc

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"
)

// OwnerLimits 约束同一发现 owner 保有的连接、实际后端工作和已发布证据。
type OwnerLimits struct {
	MaxConnections                 int `json:"max_connections"`
	MaxServiceWatchesPerConnection int `json:"max_service_watches_per_connection"`
	MaxParallelOperations          int `json:"max_parallel_operations"`
	MaxWatchStreams                int `json:"max_watch_streams"`
	MaxTransportTasks              int `json:"max_transport_tasks"`
	MaxInstancesPerService         int `json:"max_instances_per_service"`
	MaxTotalInstances              int `json:"max_total_instances"`
	MaxSnapshotBytes               int `json:"max_snapshot_bytes"`
}

// DefaultOwnerLimits 业务作用：给同一宿主的不同注册中心分配固定共享容量。
// 参数说明: 无。
// 返回：可用于创建独立 owner 的默认上限。
func DefaultOwnerLimits() OwnerLimits {
	return OwnerLimits{
		MaxConnections:                 16,
		MaxServiceWatchesPerConnection: 1024,
		MaxParallelOperations:          4,
		MaxWatchStreams:                64,
		MaxTransportTasks:              4096,
		MaxInstancesPerService:         4096,
		MaxTotalInstances:              65536,
		MaxSnapshotBytes:               64 << 20,
	}
}

// ConnectionSpec 冻结已选出的来源及启动必须确认的逻辑服务。
type ConnectionSpec struct {
	Name     string
	Provider Provider
	Options  ConnectionOptions
	Required bool
	Services []string
}

type ownerQuota struct {
	limits     OwnerLimits
	operations *semaphore.Weighted
	watches    *semaphore.Weighted
	transport  *semaphore.Weighted
	mu         sync.Mutex
	instances  int
	bytes      int
	stopping   atomic.Bool
}

type ownedConnection struct {
	source   *Connection
	required bool
	services []string
}

// Owner 是一组具名 Connection 的唯一关闭入口和共享后台配额所有者。
type Owner struct {
	mu                sync.Mutex
	connections       map[string]ownedConnection
	names             []string
	defaultConnection string
	quota             *ownerQuota
	preparing         bool
	prepared          bool
	closed            bool
}

// NewOwner 业务作用：在启动前冻结全部具名连接及其共享额度，避免部分后端已运行时才发现配置无效。
// 参数说明：
// - specs：各连接的独立 provider、策略和启动检查范围。
// - defaultConnection：调用省略 qualifier 时所用的明确连接。为空时只尝试 primary。
// - limits：整组连接共用的资源上限。
// 返回：尚未访问后端的 owner；非法额度、重复连接、无效引用及单连接配置拒绝。
func NewOwner(specs []ConnectionSpec, defaultConnection string, limits OwnerLimits) (*Owner, error) {
	if !limits.valid() || len(specs) > limits.MaxConnections {
		return nil, ErrConfig
	}
	q := &ownerQuota{
		limits:     limits,
		operations: semaphore.NewWeighted(int64(limits.MaxParallelOperations)),
		watches:    semaphore.NewWeighted(int64(limits.MaxWatchStreams)),
		transport:  semaphore.NewWeighted(int64(limits.MaxTransportTasks)),
	}
	owner := &Owner{
		connections:       make(map[string]ownedConnection, len(specs)),
		names:             make([]string, 0, len(specs)),
		defaultConnection: defaultConnection,
		quota:             q,
	}
	for _, spec := range specs {
		if _, exists := owner.connections[spec.Name]; exists {
			return nil, ErrConfig
		}
		services := slices.Clone(spec.Services)
		slices.Sort(services)
		for index, service := range services {
			if !validIdentity(service, 512) || index > 0 && services[index-1] == service {
				return nil, ErrConfig
			}
		}
		options := spec.Options
		options.MaxServices = min(options.MaxServices, limits.MaxServiceWatchesPerConnection)
		if options.MaxServices == 0 {
			options.MaxServices = limits.MaxServiceWatchesPerConnection
		}
		if options.Snapshot.MaxInstances == 0 {
			options.Snapshot.MaxInstances = limits.MaxInstancesPerService
		}
		options.Snapshot.MaxInstances = min(options.Snapshot.MaxInstances, limits.MaxInstancesPerService)
		if options.Snapshot.MaxBytes == 0 {
			options.Snapshot.MaxBytes = min(limits.MaxSnapshotBytes, 16<<20)
		}
		options.Snapshot.MaxBytes = min(options.Snapshot.MaxBytes, limits.MaxSnapshotBytes)
		source, err := NewConnection(spec.Name, spec.Provider, options)
		if err != nil {
			return nil, err
		}
		source.shared = q
		owner.connections[spec.Name] = ownedConnection{
			source:   source,
			required: spec.Required,
			services: services,
		}
		owner.names = append(owner.names, spec.Name)
	}
	if defaultConnection != "" {
		if _, exists := owner.connections[defaultConnection]; !exists {
			return nil, ErrConfig
		}
	} else if _, exists := owner.connections["primary"]; exists {
		owner.defaultConnection = "primary"
	}
	slices.Sort(owner.names)
	return owner, nil
}

// valid 业务作用：在构造后台工作池前约束全部乘积和计数宽度。
// 参数说明: 无。
// 返回：每项容量及组合可同时执行时为 true。
func (l OwnerLimits) valid() bool {
	return l.MaxConnections > 0 && l.MaxConnections <= 256 &&
		l.MaxServiceWatchesPerConnection > 0 && l.MaxServiceWatchesPerConnection <= 4096 &&
		l.MaxConnections*l.MaxServiceWatchesPerConnection <= 65536 &&
		l.MaxParallelOperations > 0 && l.MaxParallelOperations <= 4096 &&
		l.MaxWatchStreams > 0 && l.MaxWatchStreams <= 4096 &&
		l.MaxTransportTasks > 0 && l.MaxTransportTasks <= 65536 &&
		l.MaxInstancesPerService > 0 && l.MaxInstancesPerService <= 4096 &&
		l.MaxTotalInstances >= l.MaxInstancesPerService && uint64(l.MaxTotalInstances) <= 1<<32-1 &&
		l.MaxSnapshotBytes > 0 && uint64(l.MaxSnapshotBytes) <= 1<<32-1
}

// Prepare 业务作用：在公开连接之前，用真实查询确认全部需要的启动服务范围。
// 参数说明：
// - ctx：宿主共同启动期限。缺少期限时使用三十秒。
// 返回：全部必需来源取得证据时成功，超时或关闭时不授予连接访问资格。
func (o *Owner) Prepare(ctx context.Context) error {
	if o == nil || o.connections == nil || ctx == nil {
		return ErrConfig
	}
	o.mu.Lock()
	if o.closed || o.preparing {
		o.mu.Unlock()
		return ErrClosed
	}
	if o.prepared {
		o.mu.Unlock()
		return ctx.Err()
	}
	o.preparing = true
	o.mu.Unlock()
	defer func() {
		o.mu.Lock()
		o.preparing = false
		o.mu.Unlock()
	}()
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	for _, name := range o.names {
		conn := o.connections[name]
		if conn.required {
			if err := conn.confirm(ctx); err != nil {
				return err
			}
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	o.prepared = true
	return nil
}

// confirm 业务作用：必需连接的已声明服务必须实际可读取，暂时失联遵循连接自己的有界退避。
// 参数说明：
// - ctx：原应用启动截止点。
// 返回：全部服务确认后交付成功。关闭、缺失或迟到证据不使连接就绪。
func (c ownedConnection) confirm(ctx context.Context) error {
	for _, service := range c.services {
		delay := c.source.options.InitialBackoff
		for {
			watch, err := c.source.Observe(ctx, service)
			if err == nil {
				if err := c.releaseProbe(ctx, watch); err != nil {
					return err
				}
				break
			}
			if errors.Is(err, ErrClosed) || errors.Is(err, ErrAuthority) {
				return err
			}
			// 真实准备失败时保持应用关门，且限制认证和连接重试频率。
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return errors.Join(ctx.Err(), err)
			case <-c.source.ctx.Done():
				timer.Stop()
				return ErrClosed
			case <-timer.C:
			}
			delay = min(delay*2, c.source.options.MaxBackoff)
		}
	}
	return nil
}

// releaseProbe 业务作用：启动探测确认读取权后立即归还临时观察，避免服务目录宽度占满将来的观察名额。
// 参数说明：
// - ctx：等待真实探测工作退出的原启动期限。
// - watch：准备阶段唯一借用的逻辑服务观察。
// 返回：旧工作确实结束后成功。超时仍由连接关闭流程接续责任。
func (c ownedConnection) releaseProbe(ctx context.Context, watch *Watch) error {
	slot := watch.service
	watch.Close()
	source := c.source
	source.mu.Lock()
	if source.services[slot.name] == slot && slot.borrowers == 0 {
		// 尚未交付业务连接，可以直接撤回探测快照。先唤醒原任务再等待它实际退出。
		delete(source.services, slot.name)
		slot.observation.Close()
		slot.notify()
	}
	source.mu.Unlock()
	select {
	case <-slot.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Connection 业务作用：为 HTTP、gRPC 和原生观察指定某个同代发现权威。
// 参数说明：
// - name：确切 qualifier，省略仅使用已配置默认值或 primary。
// 返回：准备成功且仍开放时交付源。没有匹配的来源时拒绝，不向其它后端回退。
func (o *Owner) Connection(name string) (*Connection, error) {
	if o == nil {
		return nil, ErrConfig
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || !o.prepared {
		return nil, ErrClosed
	}
	if name == "" {
		name = o.defaultConnection
	}
	connection := o.connections[name].source
	if connection == nil {
		return nil, ErrConfig
	}
	return connection, nil
}

// StopAdmission 业务作用：一次撤销全部来源的发送资格，并取消原有实际查询或监听。
// 参数说明: 无。
// 返回：启动关闭且不等待后端退出；原工作由 Close 继续收尾。
func (o *Owner) StopAdmission() {
	if o == nil || o.quota == nil {
		return
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return
	}
	o.closed = true
	o.quota.stopping.Store(true)
	o.mu.Unlock()
	for _, name := range o.names {
		o.connections[name].source.stopAdmission()
	}
}

// Close 业务作用：停止全部连接，并等真实 provider 任务退出后再释放所借传输。
// 参数说明：
// - ctx：本次等待的期限，超时后可在下一次观察继续等待。
// 返回：全部连接确实退出时成功。
func (o *Owner) Close(ctx context.Context) error {
	if o == nil || o.quota == nil || ctx == nil {
		return ErrConfig
	}
	o.StopAdmission()
	for _, name := range o.names {
		if err := o.connections[name].source.Close(ctx); err != nil {
			return err
		}
	}
	return nil
}

// replaceSnapshot 业务作用：原子交换同一服务保留的快照容量，禁止多连接绕过共享上限。
// 参数说明：
// - current：当前仍由该服务观察持有的证据。
// - next：拟发布的证据，nil 表示撤销。
// 返回：总量允许时更新两个计数。超限保留原额度与证据。
func (q *ownerQuota) replaceSnapshot(current, next *snapshotData) bool {
	if q == nil {
		return true
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	instances, bytes := q.instances, q.bytes
	var retained *snapshotRetention
	if current != nil {
		retained = current.retention.Value()
		if retained == nil {
			instances -= len(current.ordered)
			bytes -= current.bytes
		}
	}
	if next != nil {
		if len(next.ordered) > q.limits.MaxTotalInstances-instances || next.bytes > q.limits.MaxSnapshotBytes-bytes {
			return false
		}
		instances += len(next.ordered)
		bytes += next.bytes
	}
	q.instances, q.bytes = instances, bytes
	if retained != nil {
		// 外部仍保有旧代时，保留已计费的共享余额，直到快照和候选都释放原证据。
		retained.charge.retired = true
		runtime.KeepAlive(retained)
	}
	return true
}
