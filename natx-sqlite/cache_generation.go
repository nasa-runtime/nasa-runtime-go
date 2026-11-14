package natxsqlite

import (
	"errors"
	"log/slog"
	"math"
	"sync"

	"nasa/nalog"
)

var ErrCacheGeneration = errors.New("natx-sqlite: invalid cache generation reader")

// CacheGenerationSnapshot描述原来源的保守缓存隔离历史，不是已提交序号或后续缓存交付许可。
type CacheGenerationSnapshot struct {
	OwnerID      uint64
	Generation   uint64
	ActiveWrites uint64
	Reusable     bool
	Saturated    bool
}

// CacheGenerationReader只保留独立隔离状态，不含来源、连接、SQL或关闭权限。
type CacheGenerationReader struct {
	state *cacheGenerationState
}

type cacheGenerationState struct {
	mu                  sync.Mutex
	ownerID             uint64
	generation          uint64
	writers             uint64
	enabled             bool
	saturated           bool
	uncertain           bool
	namespace           string
	identityUnavailable bool
	faults              [3]nalog.EventGate
}

type cacheWriteFence struct {
	state    *cacheGenerationState
	held     bool
	finished bool
}

// newCacheGeneration 业务作用：为原来源固定单个隔离域与随机命名空间，不按SQL、方法或请求建立状态。
// 参数说明：
// - ownerID：原来源不可复用的进程内数字身份。
// 返回：初始代际1且尚无写窗口的独立状态；随机身份不可用只永久旁路缓存，不阻止SQL，不创建任务或资源权限。
func newCacheGeneration(ownerID uint64) *cacheGenerationState {
	namespace, valid := newCacheNamespace()
	return &cacheGenerationState{
		ownerID:             ownerID,
		generation:          1,
		enabled:             valid,
		namespace:           namespace,
		identityUnavailable: !valid,
	}
}

// CacheGenerationReader 业务作用：交付原来源隔离历史的独立读者，复制公开句柄或关闭来源不重绑其状态。
// 参数说明: 无。
// 返回：有效来源的只读句柄，零来源拒绝；历史快照不替代来源、原生只读或缓存前后复验。
func (s *DataSource) CacheGenerationReader() (*CacheGenerationReader, error) {
	if s == nil || s.state == nil || s.state.cache == nil {
		return nil, ErrCacheGeneration
	}
	return &CacheGenerationReader{state: s.state.cache}, nil
}

// CacheGeneration 业务作用：读取同一原来源的当前隔离快照，不执行SQL或改变写窗口。
// 参数说明: 无。
// 返回：独立历史值，Reusable只描述本次读取时刻，不能作为之后交付缓存值的许可。
func (s *DataSource) CacheGeneration() (CacheGenerationSnapshot, error) {
	reader, err := s.CacheGenerationReader()
	if err != nil {
		return CacheGenerationSnapshot{}, err
	}
	return reader.Snapshot()
}

// Snapshot 业务作用：自洽读取原owner隔离代际、实际写窗口和永久旁路状态，不取得来源执行权。
// 参数说明: 无。
// 返回：独立值；身份不可用、停止、数值耗尽或自动提交写结果未确认后Reusable保持false，零读者拒绝。
func (r *CacheGenerationReader) Snapshot() (CacheGenerationSnapshot, error) {
	if r == nil || r.state == nil {
		return CacheGenerationSnapshot{}, ErrCacheGeneration
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return CacheGenerationSnapshot{
		OwnerID:      s.ownerID,
		Generation:   s.generation,
		ActiveWrites: s.writers,
		Reusable:     s.enabled && s.writers == 0,
		Saturated:    s.saturated,
	}, nil
}

// begin 业务作用：紧邻实际非只读step前撤销共享复用条件，不能在写入已开始后才发布保护。
// 参数说明: 无。
// 返回：本次独占收尾凭证；数值容量耗尽只永久禁用缓存，不拒绝或重试已经获权的SQL。
func (s *cacheGenerationState) begin() *cacheWriteFence {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	fence := &cacheWriteFence{state: s}
	if s.writers == math.MaxUint64 {
		s.enabled, s.saturated = false, true
		return fence
	}
	s.writers++
	fence.held = true
	return fence
}

// finish 业务作用：真实原生或事务收口后先推进保守隔离代际，再解除写窗口，避免并发加载跨越写入复用旧候选。
// 参数说明：
// - uncertain：自动提交写失败或异常、事务裁决未确认时永久禁用本来源缓存；不改变SQL事实。
// 返回：同一凭证最多结束一次，代际不回绕；不证明提交成功，不进行日志或访问来源控制锁。
func (f *cacheWriteFence) finish(uncertain bool) {
	if f == nil || f.state == nil {
		return
	}
	s := f.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.finished {
		return
	}
	f.finished = true
	if uncertain {
		s.enabled, s.uncertain = false, true
	}
	if !f.held {
		return
	}
	f.held = false
	if s.generation == math.MaxUint64 {
		s.enabled, s.saturated = false, true
	} else {
		s.generation++
	}
	s.writers--
}

// disable 业务作用：来源停止时先永久关闭缓存复用条件，历史读者不能在关闭日志或实际排干期间继续声明可复用。
// 参数说明: 无。
// 返回：仅短内存状态生效，真实在途写窗口继续由原收尾解除，不执行IO或伪造完成。
func (s *cacheGenerationState) disable() {
	if s != nil {
		s.mu.Lock()
		s.enabled = false
		s.mu.Unlock()
	}
}

// beginCacheWrite 业务作用：为自动提交或原环境事务登记真实写窗口，同一物理事务的多条写SQL只持一份保护。
// 参数说明：
// - budget：实际原生调用已固定的连接与事务身份，调用点必须在首次非只读step之前。
// 返回：自动提交窗口交给原生收尾；事务窗口保留到原事务真实裁决，读取及未step路径不调用本函数。
func beginCacheWrite(budget statementBudget) {
	if budget.cacheWrite == nil {
		return
	}
	state := budget.connection.file.pool.cache
	if budget.transaction == nil {
		*budget.cacheWrite = state.begin()
		return
	}
	t := budget.transaction
	t.scope.mu.Lock()
	if t.cacheWrite == nil {
		t.cacheWrite = state.begin()
	}
	t.scope.mu.Unlock()
}

// finishCacheWrite 业务作用：在原物理事务裁决后发布隔离历史，早于连接归还及提交后动作。
// 参数说明: 无。
// 返回：已登记写窗口恰一次结束；缺少提交或回滚确认时禁用复用，纯读事务不推进代际。
func (t *transactionState) finishCacheWrite() {
	t.scope.mu.Lock()
	fence := t.cacheWrite
	t.scope.mu.Unlock()
	fence.finish(!t.settled || t.commit == CommitUnknown || t.rollback == RollbackUnconfirmed)
}

// observe 业务作用：在原调用责任内记录缓存永久旁路的固定原因，保护已先于诊断生效。
// 参数说明: 无。
// 返回：数值耗尽、写结果未确认或身份材料不足各自有限WARN，不在锁内IO，不按SQL创建状态，不恢复本来源复用资格。
func (s *cacheGenerationState) observe() {
	if s == nil {
		return
	}
	s.mu.Lock()
	ownerID, saturated, uncertain, identityUnavailable := s.ownerID, s.saturated, s.uncertain, s.identityUnavailable
	s.mu.Unlock()
	for index, active := range [3]bool{saturated, uncertain, identityUnavailable} {
		if active {
			if decision := s.faults[index].Failure(); decision.Emit {
				fileLogger.Warn("SQLite cache reuse disabled", "operation", "cache_reuse_disabled", "source_id", ownerID, "category", index, "suppressed", decision.Suppressed)
			}
		}
	}
}

// String 业务作用：默认展示不展开隔离内部状态或其控制材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r CacheGenerationReader) String() string {
	return "natxsqlite.CacheGenerationReader"
}

// GoString 业务作用：详细格式化保持独立读者内部状态私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r CacheGenerationReader) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不递归展开读者内部引用。
// 参数说明: 无。
// 返回：固定类型文本。
func (r CacheGenerationReader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
