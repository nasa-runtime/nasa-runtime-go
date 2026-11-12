package namapper_core

import (
	"log/slog"
	"sync"
)

type MapperCacheEvent uint8

const (
	MapperCacheEventBypass MapperCacheEvent = iota + 1
	MapperCacheEventHit
	MapperCacheEventHitAfterWait
	MapperCacheEventMiss
	MapperCacheEventLoad
	MapperCacheEventLoadError
	MapperCacheEventPut
	MapperCacheEventHashKeyError
	MapperCacheEventGetError
	MapperCacheEventDecodeError
	MapperCacheEventEncodeError
	MapperCacheEventPutError
)

const MapperCacheEventCount = 12

// MapperCacheEventSnapshot保留原方法的十二类事件累计；事件可以共存，不表示逻辑调用数或数据库尝试数。
type MapperCacheEventSnapshot struct {
	Method    MapperMethod
	Events    [MapperCacheEventCount]uint64
	Saturated bool
}

type MapperCacheObserver struct {
	state *mapperCacheObserverState
}

// MapperCacheEventReader只持原统计域的读取能力，不提供Record或SQL、缓存执行及关闭资格。
type MapperCacheEventReader struct {
	state *mapperCacheObserverState
}

type mapperCacheObserverState struct {
	catalog *mapperMethodCatalogState
	cells   []mapperCacheEventCell
}

type mapperCacheEventCell struct {
	mu        sync.Mutex
	events    [MapperCacheEventCount]uint64
	saturated bool
}

// NewMapperCacheObserver 业务作用：按冻结方法目录预留固定缓存事件计数，禁止请求键、SQL或错误正文扩张标签及状态。
// 参数说明：
// - catalog：有效的原静态目录，空目录合法，同名新目录具有不同资格。
// 返回：独立统计域；不安装全局出口、不访问缓存或SQL、不创建后台任务。
func NewMapperCacheObserver(catalog *MapperMethodCatalog) (*MapperCacheObserver, error) {
	if catalog == nil || catalog.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	return &MapperCacheObserver{state: &mapperCacheObserverState{
		catalog: catalog.state,
		cells:   make([]mapperCacheEventCell, len(catalog.state.methods)),
	}}, nil
}

// Record 业务作用：累计适配器已经确认的一项缓存事件，不根据错误文本、缓存返回或loader身份推断数据库尝试。
// 参数说明：
// - method：必须属于本观察域原目录的冻结方法。
// - event：十二类固定事件之一，一次业务调用可以确认多类事件。
// 返回：有效事件计数增加；超过uint64范围时饱和并保留事实，无效身份或事件拒绝且不创建单元。
func (o *MapperCacheObserver) Record(method MapperMethod, event MapperCacheEvent) error {
	// 只接受原私有目录身份，不能用同名方法或数字槽位向另一个统计域写入事件。
	if o == nil || o.state == nil || method.catalog != o.state.catalog || method.index < 0 || method.index >= len(o.state.cells) || event < MapperCacheEventBypass || event > MapperCacheEventPutError {
		return ErrMapperObservationInvalid
	}
	cell := &o.state.cells[method.index]
	cell.mu.Lock()
	if mapperCallAdd(&cell.events[event-1], 1) {
		cell.saturated = true
	}
	cell.mu.Unlock()
	return nil
}

// Reader 业务作用：交付固定原统计域的只读句柄，使业务观察不取得计数写入或执行权限。
// 参数说明: 无。
// 返回：绑定原私有状态的读者；零值观察域拒绝，重赋原公开句柄不改变已交付读者。
func (o *MapperCacheObserver) Reader() (*MapperCacheEventReader, error) {
	if o == nil || o.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	return &MapperCacheEventReader{state: o.state}, nil
}

// ValidateCatalog 业务作用：核对读者是否属于实际执行者冻结的原方法目录，不按名称拼接观测资格。
// 参数说明：
// - catalog：执行者持有的原目录。
// 返回：原私有身份相同为nil；无效或同名新目录拒绝，不读取或修改计数。
func (r *MapperCacheEventReader) ValidateCatalog(catalog *MapperMethodCatalog) error {
	if r == nil || r.state == nil || catalog == nil || catalog.state == nil || r.state.catalog != catalog.state {
		return ErrMapperObservationInvalid
	}
	return nil
}

// Snapshot 业务作用：读取原目录顺序的独立缓存事件快照，不向读者暴露写入能力。
// 参数说明: 无。
// 返回：每个方法内自洽的十二类计数及饱和事实；不同方法不是同一时刻的原子快照，零值读者拒绝。
func (r *MapperCacheEventReader) Snapshot() ([]MapperCacheEventSnapshot, error) {
	if r == nil || r.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	result := make([]MapperCacheEventSnapshot, len(r.state.cells))
	for i := range r.state.cells {
		cell := &r.state.cells[i]
		cell.mu.Lock()
		result[i] = MapperCacheEventSnapshot{
			Method: MapperMethod{
				catalog: r.state.catalog,
				index:   i,
			},
			Events:    cell.events,
			Saturated: cell.saturated,
		}
		cell.mu.Unlock()
	}
	return result, nil
}

// Count 业务作用：按固定事件读取本快照计数，不让外部依赖数组下标或取得原统计域的写入资格。
// 参数说明：
// - event：十二类有效缓存事件之一。
// 返回：本快照的累计值；零值或未知事件拒绝，不访问原观察域。
func (s MapperCacheEventSnapshot) Count(event MapperCacheEvent) (uint64, error) {
	if event < MapperCacheEventBypass || event > MapperCacheEventPutError {
		return 0, ErrMapperObservationInvalid
	}
	return s.Events[event-1], nil
}

// String 业务作用：交付封闭缓存事件标签，避免任意缓存键或错误扩张指标维度。
// 参数说明: 无。
// 返回：有效事件的固定名称；零值及未知值为unknown，不取得记录资格。
func (event MapperCacheEvent) String() string {
	switch event {
	case MapperCacheEventBypass:
		return "bypass"
	case MapperCacheEventHit:
		return "hit"
	case MapperCacheEventHitAfterWait:
		return "hit_after_wait"
	case MapperCacheEventMiss:
		return "miss"
	case MapperCacheEventLoad:
		return "load"
	case MapperCacheEventLoadError:
		return "load_error"
	case MapperCacheEventPut:
		return "put"
	case MapperCacheEventHashKeyError:
		return "hash_key_error"
	case MapperCacheEventGetError:
		return "get_error"
	case MapperCacheEventDecodeError:
		return "decode_error"
	case MapperCacheEventEncodeError:
		return "encode_error"
	case MapperCacheEventPutError:
		return "put_error"
	default:
		return "unknown"
	}
}

// String 业务作用：默认诊断只描述缓存观察域类型，不遍历静态SQL或内部控制锁。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperCacheObserver) String() string {
	return "namapper_core.MapperCacheObserver"
}

// GoString 业务作用：详细格式化保持原方法目录和计数单元私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperCacheObserver) GoString() string {
	return o.String()
}

// LogValue 业务作用：结构化日志不枚举观察域中的静态方法或SQL。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperCacheObserver) LogValue() slog.Value {
	return slog.StringValue(o.String())
}

// String 业务作用：默认诊断不展开读者持有的原目录和计数。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MapperCacheEventReader) String() string {
	return "namapper_core.MapperCacheEventReader"
}

// GoString 业务作用：详细格式化不暴露读者内部引用或静态SQL。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MapperCacheEventReader) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不遍历读者的目录与计数单元。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MapperCacheEventReader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
