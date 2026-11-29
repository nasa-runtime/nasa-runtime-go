package natxsqlite

import (
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
	"nasa/natx"
)

const MaxDataSourceCalls = 64

var ErrDataSourceOptions = errors.New("natx-sqlite: invalid datasource declaration")
var ErrDataSourceClosed = errors.New("natx-sqlite: datasource admission closed")
var ErrDataSourceCapacity = errors.New("natx-sqlite: datasource call capacity exceeded")
var ErrDataSourceAcquire = errors.New("natx-sqlite: datasource acquire timeout")
var ErrDataSourceClose = errors.New("natx-sqlite: datasource physical close unconfirmed")

var dataSourceSequence atomic.Uint64
var dataSourceFaults [4]nalog.EventGate

type DataSourceOptions struct {
	File               FileOptions
	Connection         ConnectionOptions
	MaxConnections     int
	MinConnections     int
	AcquireTimeout     time.Duration
	OperationTimeout   time.Duration
	TransactionTimeout time.Duration
	StreamIdleTimeout  time.Duration
	MaxResultRows      int
	MaxResultBytes     int
	MinFreeBytes       uint64
	MaxWALBytes        uint64
}

type DataSourceIdentity struct {
	OwnerID     uint64
	FileOwnerID uint64
	Name        string
}

type DataSourceOwner struct {
	state *dataSourceState
}

type DataSource struct {
	state *dataSourceState
}

type dataSourceState struct {
	mu              sync.Mutex
	identity        DataSourceIdentity
	options         DataSourceOptions
	file            *FileOwner
	root            *fileReference
	capabilities    ConnectionCapabilities
	waitObserver    *natx.SQLiteConnectionWait
	children        map[uint64]*sourceConnection
	pending         []*sourceAcquire
	active          int
	lifecyclePins   int
	leased          int
	building        int
	watching        int
	prepared        bool
	stopping        bool
	closing         bool
	closed          bool
	finished        bool
	closeErr        error
	stopped         chan struct{}
	changed         chan struct{}
	done            chan struct{}
	storageSequence uint64
	storage         StorageSnapshot
	storageFaults   [3]nalog.EventGate
	maintenance     chan struct{}
	cache           *cacheGenerationState
}

type sourceConnection struct {
	owner   *ConnectionOwner
	ready   bool
	leased  bool
	unknown bool
}

type sourceAcquire struct {
	deadline time.Time
}

type DataSourceSnapshot struct {
	OwnerID           uint64
	Prepared          bool
	Stopping          bool
	Closing           bool
	Closed            bool
	CloseFailed       bool
	ActiveCalls       int
	LeasedConnections int
	Building          int
	Physical          int
	Idle              int
	Watching          int
	Waiting           int
	Storage           StorageSnapshot
}

// DefaultDataSourceOptions 业务作用：为独立文件数据源提供有限池和总预算，文件路径与创建权限仍由宿主显式决定。
// 参数说明: 无。
// 返回：四连接/预热一连接、取池3秒、普通操作及独立事务各30秒、逐行消费10秒、结果10000行/16MiB、WAL/FULL与64MiB可用空间/256MiB WAL阈值；尚未取得资源。
func DefaultDataSourceOptions() DataSourceOptions {
	return DataSourceOptions{
		Connection:         DefaultConnectionOptions(),
		MaxConnections:     4,
		MinConnections:     1,
		AcquireTimeout:     3 * time.Second,
		OperationTimeout:   30 * time.Second,
		TransactionTimeout: 30 * time.Second,
		StreamIdleTimeout:  10 * time.Second,
		MaxResultRows:      10000,
		MaxResultBytes:     16 * 1024 * 1024,
		MinFreeBytes:       64 * 1024 * 1024,
		MaxWALBytes:        256 * 1024 * 1024,
	}
}

// Validate 业务作用：在任何文件或日志IO之前核对完整来源声明，避免初始化一半才发现无界容量或非法策略。
// 参数说明: 无。
// 返回：文件、原生策略、1至64物理容量、正整毫秒预算及至少4096字节WAL阈值成立才nil；事务及逐行消费至多一小时，取池和普通操作至多一分钟，结果1至1000000行/1KiB至64MiB，MinConnections为零仍需首连确认。
func (o DataSourceOptions) Validate() error {
	if o.File.Validate() != nil || o.Connection.Validate() != nil || o.MaxConnections <= 0 || o.MaxConnections > MaxNativeConnections || o.MinConnections < 0 || o.MinConnections > o.MaxConnections || o.MaxWALBytes < 4096 {
		return ErrDataSourceOptions
	}
	// 文件尚未取得之前完整拒绝只读与写提交策略冲突，不能先创建或打开原生连接再裁决。
	if o.File.ReadOnly && o.Connection.WALAutoCheckpointPages != 0 {
		return ErrDataSourceOptions
	}
	for _, duration := range []time.Duration{o.AcquireTimeout, o.OperationTimeout} {
		if duration <= 0 || duration > time.Minute || duration%time.Millisecond != 0 {
			return ErrDataSourceOptions
		}
	}
	for _, duration := range []time.Duration{o.TransactionTimeout, o.StreamIdleTimeout} {
		if duration <= 0 || duration > time.Hour || duration%time.Millisecond != 0 {
			return ErrDataSourceOptions
		}
	}
	if o.MaxResultRows < 1 || o.MaxResultRows > MaxStatementRows || o.MaxResultBytes < 1024 || o.MaxResultBytes > MaxStatementOutput {
		return ErrDataSourceOptions
	}
	return nil
}

// DataSource 业务作用：交付只使用句柄，不转交原文件、裸连接或整个来源的关闭权限。
// 参数说明: 无。
// 返回：同一来源的独立轻量句柄；零owner拒绝，关闭后的句柄只保留历史身份并拒绝新业务。
func (o *DataSourceOwner) DataSource() (*DataSource, error) {
	if o == nil || o.state == nil {
		return nil, ErrDataSourceOptions
	}
	return &DataSource{state: o.state}, nil
}

// Identity 业务作用：读取来源的固定进程身份与配置名称，不从描述值授予文件替换或跨源SQL权限。
// 参数说明: 无。
// 返回：独立历史描述；零句柄固定拒绝，不执行IO。
func (s *DataSource) Identity() (DataSourceIdentity, error) {
	if s == nil || s.state == nil {
		return DataSourceIdentity{}, ErrDataSourceClosed
	}
	return s.state.identity, nil
}

// ConnectionWaitObserver 业务作用：交付本代 SQLite 文件池的只读取池观测，供统一指标出口组合。
// 参数说明: 无。
// 返回：原观察域句柄；未初始化来源拒绝，关闭后的读者保留本代历史事实。
func (s *DataSource) ConnectionWaitObserver() (*natx.ConnectionWaitObserver, error) {
	if s == nil || s.state == nil {
		return nil, ErrDataSourceClosed
	}
	return s.state.waitObserver.Observer()
}

// Capabilities 业务作用：读取来源首连接实际确认的固定能力，不重复打开文件或探测引擎。
// 参数说明: 无。
// 返回：独立历史能力；尚未准备或零句柄拒绝，关闭后不把历史事实当作执行资格。
func (s *DataSource) Capabilities() (ConnectionCapabilities, error) {
	if s == nil || s.state == nil {
		return ConnectionCapabilities{}, ErrDataSourceClosed
	}
	original := s.state
	original.mu.Lock()
	defer original.mu.Unlock()
	if !original.prepared {
		return ConnectionCapabilities{}, ErrDataSourceClosed
	}
	return original.capabilities, nil
}

// Snapshot 业务作用：观察来源的实际调用、物理准备与关闭责任，不把观察期限误认为已排干。
// 参数说明: 无。
// 返回：独立有界计数及停止/关闭证据，零句柄固定拒绝，不执行SQL或文件IO。
func (s *DataSource) Snapshot() (DataSourceSnapshot, error) {
	if s == nil || s.state == nil {
		return DataSourceSnapshot{}, ErrDataSourceClosed
	}
	original := s.state
	original.mu.Lock()
	defer original.mu.Unlock()
	idle := 0
	if !original.stopping {
		for _, child := range original.children {
			if child.ready && !child.leased && !child.unknown {
				native, _ := child.owner.Snapshot()
				if !native.Stopping && !native.Closed {
					idle++
				}
			}
		}
	}
	storage := original.storage
	for index := range original.storageFaults {
		storage.Suppressed[index] = original.storageFaults[index].Snapshot().Suppressed
	}
	return DataSourceSnapshot{
		OwnerID:           original.identity.OwnerID,
		Prepared:          original.prepared,
		Stopping:          original.stopping,
		Closing:           original.closing,
		Closed:            original.closed,
		CloseFailed:       original.closeErr != nil,
		ActiveCalls:       original.active,
		LeasedConnections: original.leased,
		Building:          original.building,
		Physical:          len(original.children),
		Idle:              idle,
		Watching:          original.watching,
		Waiting:           len(original.pending),
		Storage:           storage,
	}, nil
}

// notifyLocked 业务作用：唤醒等待真实池或关闭进展的调用，不创建逐key计时器或丢失代次通知。
// 参数说明: 无。
// 返回：原通知关闭并建立下一代；调用方必须持来源mu，不执行IO。
func (s *dataSourceState) notifyLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// validDataSourceName 业务作用：限定稳定来源名称，避免任意路径或控制字符成为来源身份。
// 参数说明：
// - name：宿主声明的区分大小写名称。
// 返回：1至128个ASCII字母、数字、点、下划线或连字符时true。
func validDataSourceName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for _, value := range []byte(name) {
		if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '.' || value == '_' || value == '-') {
			return false
		}
	}
	return true
}

// String 业务作用：默认展示来源使用句柄时不展开文件、SQL上下文或实际资源。
// 参数说明: 无。
// 返回：固定摘要。
func (s DataSource) String() string {
	return "natxsqlite.DataSource"
}

// GoString 业务作用：详细格式化同样保护来源材料。
// 参数说明: 无。
// 返回：固定摘要。
func (s DataSource) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构化日志不自动遍历来源状态。
// 参数说明: 无。
// 返回：固定摘要。
func (s DataSource) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// String 业务作用：默认展示关闭owner时不展开文件或内部控制材料。
// 参数说明: 无。
// 返回：固定摘要。
func (o DataSourceOwner) String() string {
	return "natxsqlite.DataSourceOwner"
}

// GoString 业务作用：详细格式化保持关闭owner材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (o DataSourceOwner) GoString() string {
	return o.String()
}

// LogValue 业务作用：日志不自动遍历关闭控制状态。
// 参数说明: 无。
// 返回：固定摘要。
func (o DataSourceOwner) LogValue() slog.Value {
	return slog.StringValue(o.String())
}
