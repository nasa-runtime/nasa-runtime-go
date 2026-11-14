package namappersqlite

import (
	"context"
	"encoding/binary"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

const cacheResultHeaderBytes = 32
const cacheResultMarker = "SQCR"
const cacheFirstResultMarker = "SQFR"
const cacheScalarResultMarker = "SQSC"

type cacheQueryShape uint8

const (
	cacheCollection cacheQueryShape = iota
	cacheFirst
	cacheScalar
)

type cachedDelivery struct {
	reader   *sqlite.CacheGenerationReader
	snapshot sqlite.CacheGenerationSnapshot
}

type cachedResultFacts struct {
	shape      cacheQueryShape
	generation uint64
	bytes      uint64
	rows       uint64
	columns    uint32
}

// valid 业务作用：在最后一次宿主诊断之后核对命中仍属于原owner的同一无写窗口时刻，不把历史快照当执行权。
// 参数说明: 无。
// 返回：未使用共享命中或当前隔离条件仍相同时true；变化只拒绝本次交付，不重放已经执行的SQL。
func (d cachedDelivery) valid() bool {
	return d.reader == nil || cacheGenerationMatches(d.reader, d.snapshot)
}

// cacheGenerationMatches 业务作用：把候选、codec与交付边界绑定到同一owner和保守代际，任何真实写窗口均关闭复用。
// 参数说明：
// - reader：原来源的独立历史读者。
// - expected：只读资格前固定的快照。
// 返回：复验时刻仍无writer、未永久旁路且身份和代际相等时true，不承诺与之后写入原子隔离。
func cacheGenerationMatches(reader *sqlite.CacheGenerationReader, expected sqlite.CacheGenerationSnapshot) bool {
	current, err := reader.Snapshot()
	return err == nil && expected.Reusable && current.Reusable && current.ActiveWrites == 0 && current.OwnerID == expected.OwnerID && current.Generation == expected.Generation
}

// execute 业务作用：在原借用中先完成实际只读资格，再同步读取或加载固定集合或首行，写入跨越时丢弃候选而不重放原SQL。
// 参数说明：
// - ctx：原Source内的固定标准预算。
// - connection：本次原执行权限，事务归属只用于默认旁路。
// - statement：与字段同源的冻结完整计划。
// - call：可选原逻辑观察，缓存命中不登记业务原生尝试。
// - field：本次实际绑定生成的固定字段。
// - stage：仅本次封闭阶段，用于原错误和日志。
// - delivery：只为最终共享命中登记纯内存复验责任。
// - load：原同连接完整SQL和映射，所有路径合计最多调用一次。
// 返回：独立集合或原错误；已完整加载值不因编码、写回或代际变化重复执行，所有回调及defer仍由原Source等待。
func (s *cachedQueryState[T]) execute(ctx context.Context, connection *sqlite.Connection, statement *sqlite.Statement, call *core.MapperCallScope, field string, stage *FailureStage, delivery *cachedDelivery, load func() ([]T, *sqlite.SQLResult, error)) ([]T, error) {
	direct := func() ([]T, error) {
		values, _, err := load()
		return values, err
	}
	expected, err := s.generation.Snapshot()
	// 事务视图、身份缺席、在途写入或永久保护都不能借共享值绕过原SQL视图，直接使用本次原权限。
	if connection.TransactionBound() || s.namespace == "" || err != nil || !expected.Reusable || expected.ActiveWrites != 0 {
		s.recordCacheEvent(core.MapperCacheEventBypass)
		return direct()
	}
	*stage = StageStatement
	// 缓存材料不能代替真实编译资格；权限、参数、尾部或列预算拒绝后不得读取共享后端。
	info, err := connection.CheckReadOnly(ctx, statement, nil)
	if err != nil {
		return nil, err
	}
	// 标量列合同先于空结果和codec；仅凭没有首行不能绕过实际多列资格。
	if s.shape == cacheScalar && len(info.Columns) != 1 {
		*stage = StageMapping
		return nil, ErrScalarColumn
	}
	// 资格期间跨越写窗口时不再复用刚才的隔离时刻，改由原连接执行完整查询。
	if !cacheGenerationMatches(&s.generation, expected) {
		s.recordCacheEvent(core.MapperCacheEventBypass)
		return direct()
	}
	if call != nil {
		_ = call.SetPath(core.MapperCallCache)
	}
	*stage = StageCacheLoad
	var loaded []T
	loadedOK := false
	var missing error
	cacheReturned := false
	defer func() {
		if !cacheReturned {
			s.recordCacheEvent(core.MapperCacheEventLoadError)
		}
	}()
	result, report, err := s.cache.GetOrLoadOptionalValidatedWithReport(ctx, s.namespace, field, s.ttl, func(_ context.Context, candidate []byte) (bool, error) {
		facts, valid := readCachedResultFacts(candidate)
		// 损坏编码交给明确解码阶段处理；已识别的旧代际、其它形状或首行缺失作为miss，不能继承不兼容结果。
		return cacheGenerationMatches(&s.generation, expected) && (!valid || facts.shape == s.shape && facts.generation == expected.Generation && (s.shape == cacheCollection || facts.rows != 0)), nil
	}, func(original context.Context) ([]byte, bool, error) {
		s.recordCacheEvent(core.MapperCacheEventMiss)
		s.recordCacheEvent(core.MapperCacheEventLoad)
		var result *sqlite.SQLResult
		var err error
		loaded, result, err = load()
		if err != nil {
			if s.shape != cacheCollection && *stage == StageNotFound && err == ErrNotFound {
				// 必需首行缺失仍由原Mapper裁决，但不把它作为缓存错误或负缓存写入传播给等待者。
				missing = err
				return nil, false, nil
			}
			return nil, false, err
		}
		loadedOK = true
		if s.shape != cacheCollection && len(loaded) == 0 {
			// 可选首行缺失是本次真实SQL事实，不存为共享负缓存，也不让其它调用继承本次缺失。
			return nil, false, nil
		}
		*stage = StageCacheEncode
		encoded, err := s.encode(original, loaded)
		if err != nil {
			return nil, false, err
		}
		// 候选始终标记资格前的代际；并发写入即使晚于SQL或编码，也不能让该回填伪装为新代际。
		return writeCachedResultFacts(cachedResultFacts{
			shape:      s.shape,
			generation: expected.Generation,
			bytes:      result.MaterializedBytes,
			rows:       uint64(len(result.Rows)),
			columns:    uint32(len(result.Columns)),
		}, encoded), true, nil
	})
	cacheReturned = true
	if err != nil {
		if missing != nil {
			// 必需缺失已先撤销原权限，由此产生的预算取消不能覆盖先发生的业务未命中。
			*stage = StageNotFound
			return nil, missing
		}
		s.recordCacheEvent(core.MapperCacheEventLoadError)
		if report.Stage == core.MapperCacheStageRead {
			s.recordCacheEvent(core.MapperCacheEventGetError)
		} else if report.Stage == core.MapperCacheStageWrite {
			s.recordCacheEvent(core.MapperCacheEventPutError)
		}
		if loadedOK && report.LoaderCompleted && (report.Stage == core.MapperCacheStageLoader || report.Stage == core.MapperCacheStageWrite) {
			reason := "encode"
			if report.Stage == core.MapperCacheStageWrite {
				*stage, reason = StageCacheLoad, "write"
			}
			// SQL已完整结束，只能交付本次原值；显式绕过不能获得第二次执行资格。
			if s.bypass(ctx, reason) {
				return loaded, nil
			}
		} else if !report.LoaderStarted {
			*stage = StageCacheLoad
			if report.Stage == core.MapperCacheStageRead && s.bypass(ctx, "read") {
				return direct()
			}
		}
		return nil, err
	}
	if result.State == core.MapperCacheAbsent {
		if missing != nil {
			*stage = StageNotFound
		}
		return loaded, missing
	}
	if result.State == core.MapperCacheLoaded {
		s.recordCacheEvent(core.MapperCacheEventPut)
		s.recover(ctx)
		return loaded, nil
	}
	if result.State == core.MapperCacheHitAfterWait {
		s.recordCacheEvent(core.MapperCacheEventHitAfterWait)
	} else {
		s.recordCacheEvent(core.MapperCacheEventHit)
	}
	// 首读或许可后复读返回的候选在进入宿主codec前再次核对；失效只回源本次尚未执行的一次SQL。
	if !cacheGenerationMatches(&s.generation, expected) {
		s.recordCacheEvent(core.MapperCacheEventBypass)
		return direct()
	}
	*stage = StageCacheDecode
	facts, valid := readCachedResultFacts(result.Bytes)
	if !valid || facts.shape != s.shape || facts.generation != expected.Generation {
		s.recordCacheEvent(core.MapperCacheEventDecodeError)
		if s.bypass(ctx, "decode") {
			return direct()
		}
		return nil, ErrCacheEntry
	}
	options := s.query.state.options
	// 先检查完整原生容量，再开放codec；不能用压缩编码或较少业务元素替代完整结果行数与字节预算。
	if facts.rows > uint64(options.MaxRows) || facts.bytes > uint64(options.MaxBytes) || facts.columns != uint32(len(info.Columns)) {
		s.recordCacheEvent(core.MapperCacheEventDecodeError)
		*stage = StageCacheResult
		return nil, sqlite.ErrStatementResult
	}
	values, rewrite, err := s.decode(ctx, result.Bytes[cacheResultHeaderBytes:])
	if err != nil {
		if s.bypass(ctx, "decode") {
			return direct()
		}
		return nil, err
	}
	count := facts.rows
	if s.shape != cacheCollection {
		count = min(count, 1)
	}
	// 交付形状与完整原生行数分别核对，首行codec不能以一项编码缩小Native实际工作预算。
	if uint64(len(values)) != count {
		s.recordCacheEvent(core.MapperCacheEventDecodeError)
		*stage = StageCacheResult
		return nil, ErrCacheEntry
	}
	if !cacheGenerationMatches(&s.generation, expected) {
		s.recordCacheEvent(core.MapperCacheEventBypass)
		return direct()
	}
	if rewrite {
		*stage = StageCacheRewrite
		encoded, err := s.encode(ctx, values)
		if err == nil && cacheGenerationMatches(&s.generation, expected) {
			// 只有完整受检候选可回写，保留原代际；并发晚到写入仍由后续代际门禁隔离。
			err = s.put(ctx, field, writeCachedResultFacts(facts, encoded))
		}
		if err != nil && !s.bypass(ctx, "rewrite") {
			return nil, err
		}
	}
	if !cacheGenerationMatches(&s.generation, expected) {
		s.recordCacheEvent(core.MapperCacheEventBypass)
		return direct()
	}
	*delivery = cachedDelivery{
		reader:   &s.generation,
		snapshot: expected,
	}
	s.recover(ctx)
	return append(make([]T, 0, len(values)), values...), nil
}

// readCachedResultFacts 业务作用：只读取固定长度的查询形状与封套事实，在任何宿主解码之前拒绝未识别材料。
// 参数说明：
// - encoded：完整缓存候选，调用期间保持不变。
// 返回：固定原生预算及代际事实；格式或基础上界非法时false，不分配与输入大小相关的附加结构。
func readCachedResultFacts(encoded []byte) (cachedResultFacts, bool) {
	if len(encoded) < cacheResultHeaderBytes {
		return cachedResultFacts{}, false
	}
	shape := cacheCollection
	switch string(encoded[:4]) {
	case cacheResultMarker:
	case cacheFirstResultMarker:
		shape = cacheFirst
	case cacheScalarResultMarker:
		shape = cacheScalar
	default:
		return cachedResultFacts{}, false
	}
	facts := cachedResultFacts{
		shape:      shape,
		generation: binary.BigEndian.Uint64(encoded[4:12]),
		bytes:      binary.BigEndian.Uint64(encoded[12:20]),
		rows:       binary.BigEndian.Uint64(encoded[20:28]),
		columns:    binary.BigEndian.Uint32(encoded[28:32]),
	}
	return facts, facts.generation != 0 && facts.bytes <= sqlite.MaxStatementOutput && facts.rows <= sqlite.MaxStatementRows && facts.columns <= 1024
}

// writeCachedResultFacts 业务作用：将本次完整原生容量与原代际绑定到独立业务编码，不从T形状反推数据库成本。
// 参数说明：
// - facts：原完整结果或已受检候选的固定事实。
// - payload：当前codec交付的独立编码。
// 返回：独立固定封套及编码；完整大小仍由实际L2配置核对，不代表缓存写入已经成功。
func writeCachedResultFacts(facts cachedResultFacts, payload []byte) []byte {
	encoded := make([]byte, cacheResultHeaderBytes+len(payload))
	marker := cacheResultMarker
	if facts.shape == cacheFirst {
		marker = cacheFirstResultMarker
	} else if facts.shape == cacheScalar {
		marker = cacheScalarResultMarker
	}
	copy(encoded, marker)
	binary.BigEndian.PutUint64(encoded[4:12], facts.generation)
	binary.BigEndian.PutUint64(encoded[12:20], facts.bytes)
	binary.BigEndian.PutUint64(encoded[20:28], facts.rows)
	binary.BigEndian.PutUint32(encoded[28:32], facts.columns)
	copy(encoded[cacheResultHeaderBytes:], payload)
	return encoded
}

// bypass 业务作用：仅为已识别缓存或codec错误执行冻结降级政策，SQL错误、容量和来源拒绝不能借此恢复资格。
// 参数说明：
// - ctx：仍由原Source持有的固定预算。
// - reason：包内固定read、encode、write、decode或rewrite，不包含宿主错误或请求材料。
// 返回：显式允许且日志后预算仍有效时true，固定WARN先登记抑制状态，不执行SQL或缓存重试。
func (s *cachedQueryState[T]) bypass(ctx context.Context, reason string) bool {
	if s.errors != core.MapperCacheErrorsBypass || ctx.Err() != nil {
		return false
	}
	s.recordCacheEvent(core.MapperCacheEventBypass)
	if event := s.degraded.Failure(); event.Emit {
		mapperLogger.Warn("SQLite Mapper cache bypassed", "operation", "cache_bypassed", "reason", reason, "source_id", s.query.state.client.identity.OwnerID, "method_slot", s.query.state.slot, "suppressed", event.Suppressed)
	}
	return ctx.Err() == nil
}

// recover 业务作用：只在完整缓存路径成功后关闭本声明的降级观察，不把SQL旁路成功当缓存恢复。
// 参数说明：
// - ctx：原Source预算，诊断之后仍由原调用复验。
// 返回：曾降级时固定INFO，不改变原权限或安装动态日志状态。
func (s *cachedQueryState[T]) recover(ctx context.Context) {
	if event := s.degraded.Recovery(); event.Emit {
		mapperLogger.Info("SQLite Mapper cache recovered", "operation", "cache_recovered", "source_id", s.query.state.client.identity.OwnerID, "method_slot", s.query.state.slot, "suppressed", event.Suppressed)
	}
}
