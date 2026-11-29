package namapper_core

import (
	"context"
	"errors"
	"slices"
)

const MaxMapperMetricSeries = 1000000

var ErrMapperMetricsInvalid = errors.New("namapper-core: invalid metrics source")
var ErrMapperMetricsCapacity = errors.New("namapper-core: metric series capacity exceeded")

type MapperMetricsLimits struct {
	MaxSeries int
}

type MapperMetricsConfig struct {
	Catalog  *MapperMethodCatalog
	Calls    *MapperCallObserver
	Database *MapperDatabaseObserver
	Streams  *MapperStreamObserver
	Limits   MapperMetricsLimits
}

type MapperMetricsSource struct {
	state *mapperMetricsSourceState
}

// MapperDatabaseMetricsReader 交付一个固定方法目录的实际底层执行快照。
type MapperDatabaseMetricsReader interface {
	// Snapshot 业务作用：向只读出口交付原数据库窗口的执行事实。
	// 参数说明: 无。
	// 返回：按原目录完整排序的独立值，保留原私有方法句柄；只读取观察域，无 SQL 或后台任务。
	Snapshot() ([]MapperDatabaseSnapshot, error)
}

type mapperMetricsSourceState struct {
	catalog    *mapperMethodCatalogState
	calls      *mapperCallObserverState
	database   MapperDatabaseMetricsReader
	streams    *mapperStreamObserverState
	methods    []int
	recordRows bool
	series     int
	samples    int
}

// DefaultMapperMetricsLimits 业务作用：为一次完整静态目录快照预设有限时间序列预算。
// 参数说明: 无。
// 返回：最多100000条展开序列的独立配置值，不按请求动态增加容量。
func DefaultMapperMetricsLimits() MapperMetricsLimits {
	return MapperMetricsLimits{MaxSeries: 100000}
}

// NewMapperMetricsSource 业务作用：冻结原目录和三个观察域，并在交付前审计包含直方图展开的最坏序列容量。
// 参数说明：
// - config：必须是同一原目录的Call、Database和Stream观察域；MaxSeries为1至1000000。
// 返回：只读结构化指标源，空目录合法；身份或预算不符整体拒绝，不取得数据库、创建后台任务或安装全局出口。
func NewMapperMetricsSource(config MapperMetricsConfig) (*MapperMetricsSource, error) {
	if config.Catalog == nil || config.Catalog.state == nil || config.Database == nil || config.Database.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	database := config.Database.state
	if database.catalog != config.Catalog.state || len(database.cells) != len(database.catalog.methods) {
		return nil, ErrMapperMetricsInvalid
	}
	return newMapperMetricsSource(config, &MapperDatabaseObserver{state: database})
}

// NewMapperMetricsSourceWithDatabaseReader 业务作用：在复用原逻辑和流观察域的同时，读取由嵌入式驱动已经登记的真实执行窗口。
// 参数说明：
// - config：原方法目录、逻辑和流观察域及完整预算；Database 必须为空。
// - reader：原驱动绑定的固定只读数据库快照提供者，不取得 SQL 或调用方上下文权限。
// 返回：中立指标读者；构造只核对静态域。采集时校对原方法身份，失效或混入其它目录时整体拒绝。
func NewMapperMetricsSourceWithDatabaseReader(config MapperMetricsConfig, reader MapperDatabaseMetricsReader) (*MapperMetricsSource, error) {
	if config.Database != nil || reader == nil {
		return nil, ErrMapperMetricsInvalid
	}
	return newMapperMetricsSource(config, reader)
}

// newMapperMetricsSource 业务作用：复用完整静态预算构造，保留三个原观察域及其固定目录资格。
// 参数说明：
// - config：当前原方法目录、逻辑和流观察域及完整预算。
// - database：已选定的唯一数据库读取入口。
// 返回：完成固定系列预留的独立源，出现错误时不交付部分目录。
func newMapperMetricsSource(config MapperMetricsConfig, database MapperDatabaseMetricsReader) (*MapperMetricsSource, error) {
	if config.Catalog == nil || config.Catalog.state == nil || config.Calls == nil || config.Calls.state == nil || config.Streams == nil || config.Streams.state == nil || config.Limits.MaxSeries < 1 || config.Limits.MaxSeries > MaxMapperMetricSeries {
		return nil, ErrMapperMetricsInvalid
	}
	catalog, calls, streams := config.Catalog.state, config.Calls.state, config.Streams.state
	if calls.catalog != catalog || streams.catalog != catalog || len(calls.cells) != len(catalog.methods) || len(streams.cells) != len(catalog.methods) {
		// 同名目录没有共享的原观察身份，不能把互不相关的计数拼成一个方法的事实。
		return nil, ErrMapperMetricsInvalid
	}
	state := &mapperMetricsSourceState{
		catalog:    catalog,
		calls:      calls,
		database:   database,
		streams:    streams,
		methods:    make([]int, len(catalog.methods)),
		recordRows: true,
	}
	for index := range state.methods {
		state.methods[index] = index
	}
	state.reserve()
	if state.series > config.Limits.MaxSeries {
		// 必须先满足整份目录的预算，不能静默丢掉一部分方法或终态后声称快照完整。
		return nil, ErrMapperMetricsCapacity
	}
	return &MapperMetricsSource{state: state}, nil
}

// ForDatasource 业务作用：从同一静态方法观察域交付一个实际数据源负责的指标，避免多个客户端共用方法目录时重复声明其它来源。
// 参数说明：
// - driver：实际数据源的固定协议名，取 mysql、postgresql 或 sqlite。
// - datasource：已经受信的实际来源名，使用方法目录的精确名称。
// - recordRows：是否允许在已有权限内输出已交付或协议确认的行数。
// 返回：共享原只读观察单元与独立固定预算的指标源，无匹配时为空。再次投影只可收窄原范围。
func (s *MapperMetricsSource) ForDatasource(driver, datasource string, recordRows bool) (*MapperMetricsSource, error) {
	if s == nil || s.state == nil || len(datasource) > 128 || !mapperCatalogName(datasource, true) {
		return nil, ErrMapperMetricsInvalid
	}
	switch driver {
	case "mysql", "postgresql", "sqlite":
	default:
		return nil, ErrMapperMetricsInvalid
	}
	state := *s.state
	state.methods = nil
	state.recordRows = recordRows && state.recordRows
	for _, index := range s.state.methods {
		method := state.catalog.methods[index]
		if method.Driver == driver && method.Datasource == datasource {
			state.methods = append(state.methods, index)
		}
	}
	state.reserve()
	return &MapperMetricsSource{state: &state}, nil
}

// reserve 业务作用：按已冻结的归属及行数政策重新计算完整序列，避免跨来源预留或漏计真实直方图展开。
// 参数说明: 无。
// 返回：在构造期写入对应形状的序列和样本数，已有观察单元保持原样。
func (s *mapperMetricsSourceState) reserve() {
	s.series, s.samples = 0, 0
	for _, index := range s.methods {
		s.series += 15 + 6*(len(mapperCallLatencyBounds)+3) + 16 + 4
		s.samples += 41
		if !s.recordRows {
			s.series--
			s.samples--
		}
		if s.catalog.methods[index].Operation == "stream" {
			s.series += MapperStreamOutcomeCount + 3*(len(mapperStreamLifetimeBounds)+3) + 7*(len(mapperCallLatencyBounds)+3) + 1
			s.samples += 16
		}
	}
}

// WorstCaseSeries 业务作用：交付预检时已经计算的完整展开序列上界，供宿主规划指标出口容量。
// 参数说明: 无。
// 返回：含固定零值系列、有限与无限桶及sum/count的上界；零值source拒绝，不临时扩张目录。
func (s *MapperMetricsSource) WorstCaseSeries() (int, error) {
	if s == nil || s.state == nil {
		return 0, ErrMapperMetricsInvalid
	}
	return s.state.series, nil
}

// Descriptors 业务作用：交付固定指标名称、标签、类型和秒分桶，不允许出口从请求推导新维度。
// 参数说明: 无。
// 返回：独立描述列表；不含SQL、凭据或错误，修改返回值不改变后续快照。
func (s *MapperMetricsSource) Descriptors() ([]MapperMetricDescriptor, error) {
	if s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	descriptors := mapperMetricDescriptors()
	if !s.state.recordRows {
		descriptors = slices.DeleteFunc(descriptors, func(descriptor MapperMetricDescriptor) bool {
			return descriptor.Name == "namapper_rows_total"
		})
	}
	return descriptors, nil
}

// Snapshot 业务作用：把原固定观察域转换成同源结构化指标，在出口之外保留数据库与流的各自事实边界。
// 参数说明：
// - ctx：本次纯读取与转换预算，取消不交付半份样本。
// 返回：独立样本；每个观察域内方法快照自洽，跨方法和观察域不承诺整体原子，不取得连接或执行I/O。
func (s *MapperMetricsSource) Snapshot(ctx context.Context) ([]MapperMetricSample, error) {
	if ctx == nil || s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	state := s.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	calls, err := (&MapperCallObserver{state: state.calls}).Snapshot()
	if err != nil {
		return nil, err
	}
	database, err := state.database.Snapshot()
	if err != nil {
		return nil, err
	}
	if len(database) != len(state.catalog.methods) {
		return nil, ErrMapperMetricsInvalid
	}
	streams, err := (&MapperStreamObserver{state: state.streams}).Snapshot()
	if err != nil {
		return nil, err
	}
	result := make([]MapperMetricSample, 0, state.samples)
	for _, index := range state.methods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// 原驱动读者只能交付当前槽的私有方法，拒绝同名其它目录或错位快照。
		if database[index].Method.catalog != state.catalog || database[index].Method.index != index {
			return nil, ErrMapperMetricsInvalid
		}
		method := state.catalog.methods[index]
		result = appendMapperMethodMetrics(result, method, calls[index], database[index], streams[index], state.recordRows)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result[:len(result):len(result)], nil
}

// String 业务作用：指标源默认诊断不展开静态目录、来源或SQL材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperMetricsSource) String() string {
	return "namapper_core.MapperMetricsSource"
}

// GoString 业务作用：详细格式化同样保持原指标绑定私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperMetricsSource) GoString() string {
	return s.String()
}
