package namapper_core

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
)

var ErrMapperCacheInvalid = errors.New("namapper: invalid L2 cache declaration or call")
var ErrMapperCacheCapacity = errors.New("namapper: L2 cache capacity exceeded")
var ErrMapperCacheClosed = errors.New("namapper: L2 cache admission closed")

// MapperL2Cache 借用宿主的同步缓存实现；方法须并发安全，返回及输入材料在同步调用期间保持稳定。
type MapperL2Cache interface {
	// Get 业务作用：读取命名空间内的编码查询结果，不执行数据库加载。
	// 参数说明：
	// - ctx：本次调用原预算，须等待实际读操作退出。
	// - key：包含业务授权域、后端及来源的命名空间。
	// - hashKey：由最终SQL和绑定值派生的查询字段。
	// 返回：独立且稳定的编码及命中标记；空编码可命中，错误不表示未命中。
	Get(ctx context.Context, key, hashKey string) ([]byte, bool, error)
	// Put 业务作用：确认编码结果的缓存写入，不承诺与业务事务原子提交。
	// 参数说明：
	// - ctx：本次写入原预算。
	// - key：原命名空间。
	// - hashKey：原查询字段。
	// - value：本次写入的稳定编码。
	// - ttlMilliseconds：nil表示由后端解释缺省，非nil值按后端合同解释。
	// 返回：已确认写入为nil；失败可能已经生效，宿主不得自动重试业务SQL。
	Put(ctx context.Context, key, hashKey string, value []byte, ttlMilliseconds *uint64) error
	// Evict 业务作用：删除原命名空间内的一个查询字段。
	// 参数说明：
	// - ctx：删除原预算。
	// - key：原命名空间。
	// - hashKey：原查询字段。
	// 返回：后端删除确认或原失败；不撤销正在执行的loader及其后续写入。
	Evict(ctx context.Context, key, hashKey string) error
	// ClearKey 业务作用：清理原命名空间内的全部查询字段。
	// 参数说明：
	// - ctx：清理原预算。
	// - key：原命名空间。
	// 返回：后端清理确认或原失败；不提供跨进程或事务提交后的失效顺序。
	ClearKey(ctx context.Context, key string) error
}

type MapperCacheLoadState uint8

const (
	MapperCacheHit MapperCacheLoadState = iota + 1
	MapperCacheHitAfterWait
	MapperCacheLoaded
	MapperCacheAbsent
)

type MapperCacheLoad struct {
	Bytes []byte
	State MapperCacheLoadState
}

type SingleFlightMapperL2CacheConfig struct {
	Inner         MapperL2Cache
	MaxInFlight   int
	MaxFlights    int
	MaxKeyBytes   int
	MaxValueBytes int
}

type MapperCacheSnapshot struct {
	Closed   bool
	Drained  bool
	InFlight int
	Flights  int
}

// SingleFlightMapperL2Cache 在有界同步调用内合并同一查询的未命中，不创建后台loader或拥有后端关闭权。
type SingleFlightMapperL2Cache struct {
	state *singleFlightMapperCacheState
}

type singleFlightMapperCacheState struct {
	config   SingleFlightMapperL2CacheConfig
	mu       sync.Mutex
	closed   bool
	stopping bool
	drained  bool
	active   int
	done     chan struct{}
	flights  map[[2]string]*mapperCacheFlight
}

type mapperCacheFlight struct {
	refs   int
	permit chan struct{}
}

// NewSingleFlightMapperL2Cache 业务作用：冻结原缓存后端与完整容量，为同进程相同查询提供同步互斥加载。
// 参数说明：
// - config：有效非nil后端；MaxInFlight为1至4096，MaxFlights为1至MaxInFlight，MaxKeyBytes为1至MaxCacheHashKeyBytes，MaxValueBytes为1至MaxCacheCodecBytes。
// 返回：独立准入与排干句柄；无效配置不调用后端，不安装全局入口，不建立连接或接管后端生命周期。
func NewSingleFlightMapperL2Cache(config SingleFlightMapperL2CacheConfig) (*SingleFlightMapperL2Cache, error) {
	if config.Inner == nil || config.MaxInFlight < 1 || config.MaxInFlight > 4096 || config.MaxFlights < 1 || config.MaxFlights > config.MaxInFlight || config.MaxKeyBytes < 1 || config.MaxKeyBytes > MaxCacheHashKeyBytes || config.MaxValueBytes < 1 || config.MaxValueBytes > MaxCacheCodecBytes {
		observeMapperCache(context.Background(), true, ErrMapperCacheInvalid)
		return nil, ErrMapperCacheInvalid
	}
	cache := &SingleFlightMapperL2Cache{state: &singleFlightMapperCacheState{
		config:  config,
		done:    make(chan struct{}),
		flights: make(map[[2]string]*mapperCacheFlight),
	}}
	mapperCacheLogger.Info("Mapper L2 cache prepared", "operation", "cache_prepared", "max_in_flight", config.MaxInFlight, "max_flights", config.MaxFlights)
	return cache, nil
}

// Get 业务作用：在原准入及字节预算内读取编码，不进入加载互斥表。
// 参数说明：
// - ctx：原读取预算，取消不提前释放尚未返回的后端。
// - key：原授权命名空间，非空且满足入口字节上限。
// - hashKey：原查询字段，非空且与命名空间合计满足入口字节上限。
// 返回：独立编码及命中标记，空编码可命中；失败不交付部分编码或自动回源。
func (c *SingleFlightMapperL2Cache) Get(ctx context.Context, key, hashKey string) (value []byte, found bool, err error) {
	state, err := c.enter(ctx, key, hashKey, false)
	if err != nil {
		return nil, false, err
	}
	defer state.leave()
	completed := false
	defer func() {
		observeMapperCache(ctx, completed, err)
	}()
	value, found, err = state.read(ctx, key, hashKey, nil)
	completed = true
	return value, found, err
}

// Put 业务作用：在原准入内同步写入独立编码，不因失败自动重放写入。
// 参数说明：
// - ctx：原写入预算。
// - key：原授权命名空间。
// - hashKey：原查询字段。
// - value：调用期间稳定的编码，超过原字节预算时不调用后端。
// - ttlMilliseconds：原TTL声明，宿主回调之前按值冻结，具体缺省和零值语义由后端解释。
// 返回：后端与原预算均成功时nil；失败保留原原因，不保证写入未生效。
func (c *SingleFlightMapperL2Cache) Put(ctx context.Context, key, hashKey string, value []byte, ttlMilliseconds *uint64) (err error) {
	ttl := mapperCacheTTL(ttlMilliseconds)
	state, err := c.enter(ctx, key, hashKey, false)
	if err != nil {
		return err
	}
	defer state.leave()
	completed := false
	defer func() {
		observeMapperCache(ctx, completed, err)
	}()
	err = state.write(ctx, key, hashKey, value, ttl)
	completed = true
	return err
}

// Evict 业务作用：在真实同步责任内删除一个字段，不将删除解释为加载栅栏。
// 参数说明：
// - ctx：原删除预算。
// - key：原命名空间。
// - hashKey：原查询字段。
// 返回：后端及预算确认或原失败；已经接纳的loader仍可能随后写入。
func (c *SingleFlightMapperL2Cache) Evict(ctx context.Context, key, hashKey string) (err error) {
	return c.remove(ctx, key, hashKey, false)
}

// ClearKey 业务作用：在真实同步责任内清理一个命名空间，不虚构事务或跨进程失效顺序。
// 参数说明：
// - ctx：原清理预算。
// - key：原命名空间。
// 返回：后端及预算确认或原失败；不撤销其它已接纳调用。
func (c *SingleFlightMapperL2Cache) ClearKey(ctx context.Context, key string) (err error) {
	return c.remove(ctx, key, "", true)
}

// remove 业务作用：统一字段与命名空间清理的准入、原后端调用及真实退出诊断。
// 参数说明：
// - ctx：原调用预算。
// - key：原命名空间。
// - hashKey：字段清理时的原字段。
// - namespace：是否清理整个命名空间。
// 返回：后端和预算均成功时nil，不增加重试或失效权威。
func (c *SingleFlightMapperL2Cache) remove(ctx context.Context, key, hashKey string, namespace bool) (err error) {
	state, err := c.enter(ctx, key, hashKey, namespace)
	if err != nil {
		return err
	}
	defer state.leave()
	completed := false
	defer func() {
		observeMapperCache(ctx, completed, err)
	}()
	if err = ctx.Err(); err == nil {
		if namespace {
			err = state.config.Inner.ClearKey(ctx, key)
		} else {
			err = state.config.Inner.Evict(ctx, key, hashKey)
		}
	}
	err = mapperCacheResult(ctx, err)
	completed = true
	return err
}

// GetOrLoad 业务作用：合并同进程同命名空间及查询字段的未命中，在取得许可后复读，仍缺失才同步回源并写入。
// 参数说明：
// - ctx：当前调用原预算；等待者取消只退出自身，不取消其它调用的loader。
// - key：包含完整授权、后端及来源的原命名空间。
// - hashKey：最终SQL及绑定值派生的原查询字段。
// - ttlMilliseconds：入口冻结的写回TTL，含义由原后端解释。
// - loader：本调用的同步回源，必须有相同授权及数据语义，不得派生无人等待的工作或在同一包装器内递归等待自身字段。
// 返回：独立编码及Hit、HitAfterWait或Loaded状态；任何读、加载、写或预算失败不交付结果，不把失败广播为其它等待者的结果。
func (c *SingleFlightMapperL2Cache) GetOrLoad(ctx context.Context, key, hashKey string, ttlMilliseconds *uint64, loader func(context.Context) ([]byte, error)) (result MapperCacheLoad, err error) {
	if loader == nil {
		observeMapperCache(ctx, true, ErrMapperCacheInvalid)
		return result, ErrMapperCacheInvalid
	}
	return c.getOrLoad(ctx, key, hashKey, ttlMilliseconds, func(ctx context.Context) ([]byte, bool, error) {
		encoded, err := loader(ctx)
		return encoded, true, err
	})
}

// GetOrLoadOptional 业务作用：在同一有界合并加载责任内区分完整编码与业务确认缺失，不把缺失当失败或写成空缓存。
// 参数说明：
// - ctx：原预算与任务身份，取消不提前释放真实后端或loader责任。
// - key：包含完整来源与业务授权域的命名空间。
// - hashKey：实际SQL及同源参数快照生成的字段。
// - ttlMilliseconds：与普通加载相同的原写入政策，即使可能缺失仍须有效。
// - loader：同步回源，found为false时编码必须为空；错误优先，缺失不缓存、不作为其它等待者的共享结果。
// 返回：命中或加载时保留原三个状态；回源确认缺失为MapperCacheAbsent和空Bytes，不调用Put，后续调用仍自行回源。
func (c *SingleFlightMapperL2Cache) GetOrLoadOptional(ctx context.Context, key, hashKey string, ttlMilliseconds *uint64, loader func(context.Context) ([]byte, bool, error)) (MapperCacheLoad, error) {
	return c.getOrLoad(ctx, key, hashKey, ttlMilliseconds, loader)
}

// getOrLoad 业务作用：为普通与可缺失回源共用原准入、实际完成诊断及完整合并加载生命周期。
// 参数说明：
// - ctx：原执行预算，不刷新期限。
// - key：原授权命名空间。
// - hashKey：原字段身份。
// - ttlMilliseconds：入口冻结的原TTL。
// - loader：有效同步回源，返回编码、存在事实及原错误。
// 返回：完整状态与原原因，参数拒绝零后端调用，真实SDK及defer结束后才归还owner责任。
func (c *SingleFlightMapperL2Cache) getOrLoad(ctx context.Context, key, hashKey string, ttlMilliseconds *uint64, loader func(context.Context) ([]byte, bool, error)) (result MapperCacheLoad, err error) {
	result, _, err = c.GetOrLoadOptionalWithReport(ctx, key, hashKey, ttlMilliseconds, loader)
	return result, err
}

// load 业务作用：以真实两段字段身份管理有界互斥，失败、取消和异常均在最后引用退出后回收表项。
// 参数说明：
// - ctx：已经准入的原预算。
// - key：原命名空间。
// - hashKey：原查询字段。
// - ttl：入口私有TTL副本。
// - loader：取得当前字段许可并复读未命中后才执行的同步回源，明确缺失时不产生缓存写入。
// - report：仅本次调用持有的阶段与loader事实，不接受宿主传入的可变报告。
// - validate：可选原调用候选校验，首读与许可后复读都执行，拒绝候选按未命中处理。
// 返回：命中、完成写回或确认缺失；写入不确定时返回失败，不自动重跑loader。
func (s *singleFlightMapperCacheState) load(ctx context.Context, key, hashKey string, ttl *uint64, loader func(context.Context) ([]byte, bool, error), report *MapperCacheLoadReport, validate func(context.Context, []byte) (bool, error)) (MapperCacheLoad, error) {
	report.Stage = MapperCacheStageTTL
	if validator, ok := s.config.Inner.(mapperCacheTTLValidator); ok {
		if err := validator.validateWriteTTL(ttl); err != nil {
			return MapperCacheLoad{}, err
		}
	}
	report.Stage = MapperCacheStageRead
	value, found, err := s.readValidated(ctx, key, hashKey, report, validate)
	if err != nil {
		return MapperCacheLoad{}, err
	}
	if found {
		return MapperCacheLoad{
			Bytes: value,
			State: MapperCacheHit,
		}, nil
	}
	identity := [2]string{key, hashKey}
	report.Stage = MapperCacheStageFlight
	s.mu.Lock()
	flight := s.flights[identity]
	if flight == nil {
		if len(s.flights) == s.config.MaxFlights {
			s.mu.Unlock()
			return MapperCacheLoad{}, ErrMapperCacheCapacity
		}
		flight = &mapperCacheFlight{permit: make(chan struct{}, 1)}
		flight.permit <- struct{}{}
		s.flights[identity] = flight
	}
	flight.refs++
	s.mu.Unlock()
	defer s.releaseFlight(identity, flight)
	report.Stage = MapperCacheStageWait
	select {
	case <-ctx.Done():
		return MapperCacheLoad{}, ctx.Err()
	case <-flight.permit:
	}
	defer func() {
		flight.permit <- struct{}{}
	}()
	// 许可可能与取消同时就绪；持有许可也须复验原预算，不能据此开始新的后端动作。
	if err := ctx.Err(); err != nil {
		return MapperCacheLoad{}, err
	}
	report.Stage = MapperCacheStageRead
	value, found, err = s.readValidated(ctx, key, hashKey, report, validate)
	if err != nil {
		return MapperCacheLoad{}, err
	}
	if found {
		return MapperCacheLoad{
			Bytes: value,
			State: MapperCacheHitAfterWait,
		}, nil
	}
	// 执行事实先于宿主回调；正常返回错误也不能让外层误以为loader尚未开始。
	report.Stage = MapperCacheStageLoader
	report.LoaderStarted = true
	value, found, err = loader(ctx)
	report.LoaderCompleted = true
	if err = mapperCacheResult(ctx, err); err != nil {
		return MapperCacheLoad{}, err
	}
	report.Stage = MapperCacheStageValue
	if !found {
		if len(value) != 0 {
			return MapperCacheLoad{}, ErrMapperCacheInvalid
		}
		// 确认缺失只属于本次实际回源，不能写入空编码或让其它等待者继承未经自身确认的结果。
		return MapperCacheLoad{State: MapperCacheAbsent}, nil
	}
	if len(value) > s.config.MaxValueBytes {
		return MapperCacheLoad{}, ErrMapperCacheCapacity
	}
	// 返回编码与后端写入各持独立副本，后端修改输入不能改变交付给当前业务的结果。
	result := bytes.Clone(value)
	report.Stage = MapperCacheStageWrite
	if err := s.write(ctx, key, hashKey, result, ttl); err != nil {
		return MapperCacheLoad{}, err
	}
	return MapperCacheLoad{
		Bytes: result,
		State: MapperCacheLoaded,
	}, nil
}

// read 业务作用：在每次实际读取前后复验原预算，超限或后端失败不能被转换为未命中。
// 参数说明：
// - ctx：原预算。
// - key：原命名空间。
// - hashKey：原查询字段。
// - report：可选的本次加载报告，编码超过原容量时与后端读取错误分阶段记录。
// 返回：独立编码及命中，失败不交付材料；不限制后端内部的分配。
func (s *singleFlightMapperCacheState) read(ctx context.Context, key, hashKey string, report *MapperCacheLoadReport) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	value, found, err := s.config.Inner.Get(ctx, key, hashKey)
	if err = mapperCacheResult(ctx, err); err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	if len(value) > s.config.MaxValueBytes {
		if report != nil {
			report.Stage = MapperCacheStageValue
		}
		return nil, false, ErrMapperCacheCapacity
	}
	return bytes.Clone(value), true, nil
}

// write 业务作用：先限额并复验预算，再以私有编码和TTL调用原后端，不重复写入。
// 参数说明：
// - ctx：原预算。
// - key：原命名空间。
// - hashKey：原查询字段。
// - value：原稳定编码。
// - ttl：入口冻结的TTL。
// 返回：原后端或预算失败，成功不表示业务事务已提交。
func (s *singleFlightMapperCacheState) write(ctx context.Context, key, hashKey string, value []byte, ttl *uint64) error {
	if len(value) > s.config.MaxValueBytes {
		return ErrMapperCacheCapacity
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.config.Inner.Put(ctx, key, hashKey, bytes.Clone(value), mapperCacheTTL(ttl))
	return mapperCacheResult(ctx, err)
}

// mapperCacheTTL 业务作用：在宿主回调前固定本次可选TTL，避免后端修改调用者或其它阶段的声明。
// 参数说明：
// - value：调用者稳定的可选TTL指针。
// 返回：独立值或nil，保持完整uint64与nil、零值的区别。
func mapperCacheTTL(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	frozen := *value
	return &frozen
}

// mapperCacheResult 业务作用：原回调失败优先于随后取消，不调用宿主错误的格式化或匹配方法。
// 参数说明：
// - ctx：原预算。
// - cause：原同步回调的返回错误。
// 返回：优先原错误，否则原预算错误，不自动重试或推断后端副作用。
func mapperCacheResult(ctx context.Context, cause error) error {
	if cause != nil {
		return cause
	}
	return ctx.Err()
}

// String 业务作用：默认诊断不展开后端、命名空间、查询字段或缓存正文。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c SingleFlightMapperL2Cache) String() string {
	return "namapper_core.SingleFlightMapperL2Cache"
}

// GoString 业务作用：详细格式化同样保持原后端与缓存材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c SingleFlightMapperL2Cache) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构化诊断不访问后端或公开缓存材料。
// 参数说明: 无。
// 返回：固定类型摘要，不调用宿主方法。
func (c SingleFlightMapperL2Cache) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
