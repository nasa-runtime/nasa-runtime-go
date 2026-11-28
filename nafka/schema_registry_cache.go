package nafka

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

const (
	maxSchemaCacheTTL          = 365 * 24 * time.Hour
	defaultSchemaCacheCapacity = 256
	defaultSchemaCacheTTL      = 5 * time.Minute
	defaultSchemaNegativeTTL   = 5 * time.Second
	defaultSchemaPending       = 4096
)

type schemaRegistryLookups struct {
	mu          sync.Mutex
	entries     map[int32]*list.Element
	recent      list.List
	flights     map[int32]*schemaLookupFlight
	pending     int
	capacity    int
	maxFlights  int
	maxRequests int
	maxPending  int
	controls    int
	positiveTTL time.Duration
	negativeTTL time.Duration
	active      sync.WaitGroup
	closed      bool
	stopping    chan struct{}
	done        chan struct{}
	closeErr    error
	metrics     schemaRegistryCounts
}

type schemaCacheEntry struct {
	id      int32
	schema  RegisteredSchema
	expires time.Time
}

type schemaLookupFlight struct {
	done   chan struct{}
	schema RegisteredSchema
	err    error
}

// SchemaByID 业务作用：读取所属 Registry 的完整 schema，并合并同 ID 的并发查询。
// 参数说明：
// - ctx：本次调用等待的上下文。取消等待不会结束其他调用共享的 HTTP 请求。
// - id：应用已经批准的同一 Registry 内的正 ID。
// 返回：未过期且可用的定义或固定失败。每次调用记录一个查询结局，只有有效定义和实际 404 可被缓存。
func (r *ConfluentSchemaRegistry) SchemaByID(ctx context.Context, id int32) (_ RegisteredSchema, err error) {
	if r == nil || r.client == nil {
		return RegisteredSchema{}, ErrSchemaRegistryClosed
	}
	lookups := &r.lookups
	outcome := schemaLookupFetchFailed
	admitted := false
	defer func() {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			outcome = schemaLookupCancelled
		}
		lookups.mu.Lock()
		if admitted {
			lookups.pending--
		}
		// 记录调用方实际收到的唯一结果，后台轮次完成时只发布缓存。
		count := &lookups.metrics.lookups[outcome]
		*count = addSchemaCount(*count, 1)
		lookups.mu.Unlock()
	}()
	if ctx == nil {
		return RegisteredSchema{}, ErrSchemaRegistryConfig
	}
	if id <= 0 {
		return RegisteredSchema{}, ErrSchemaID
	}
	if err := ctx.Err(); err != nil {
		return RegisteredSchema{}, err
	}
	lookups.mu.Lock()
	if lookups.closed {
		lookups.mu.Unlock()
		return RegisteredSchema{}, ErrSchemaRegistryClosed
	}
	if lookups.pending >= lookups.maxPending {
		lookups.mu.Unlock()
		return RegisteredSchema{}, ErrSchemaRegistryCapacity
	}
	lookups.pending++
	admitted = true
	lookups.mu.Unlock()

	for {
		if err := ctx.Err(); err != nil {
			return RegisteredSchema{}, err
		}
		lookups.mu.Lock()
		if lookups.closed {
			lookups.mu.Unlock()
			return RegisteredSchema{}, ErrSchemaRegistryClosed
		}
		if entry, found := lookups.cached(id, time.Now()); found {
			lookups.mu.Unlock()
			if entry.ID == 0 {
				outcome = schemaLookupNegativeCacheHit
				return RegisteredSchema{}, ErrSchemaNotFound
			}
			outcome = schemaLookupCacheHit
			return entry, nil
		}
		flight, joined := lookups.flights[id]
		if !joined {
			if len(lookups.flights) >= lookups.maxFlights || len(lookups.flights)+lookups.controls >= lookups.maxRequests {
				lookups.mu.Unlock()
				return RegisteredSchema{}, ErrSchemaRegistryCapacity
			}
			// 先登记唯一实际查询，再交给独立 HTTP 生命周期。取消单个等待者不会提前释放这一轮。
			flight = &schemaLookupFlight{done: make(chan struct{})}
			lookups.flights[id] = flight
			lookups.active.Add(1)
			go r.completeSchemaLookup(id, flight)
		}
		lookups.mu.Unlock()
		select {
		case <-ctx.Done():
			return RegisteredSchema{}, ctx.Err()
		case <-lookups.stopping:
			return RegisteredSchema{}, ErrSchemaRegistryClosed
		case <-flight.done:
			// 共享等待者重新核查缓存，失败轮次结束后只有下一位实际拥有者能重新发请求。
			if !joined {
				if flight.err == nil {
					outcome = schemaLookupFetched
				} else if errors.Is(flight.err, ErrSchemaNotFound) {
					outcome = schemaLookupFetchedMissing
				}
				return flight.schema, flight.err
			}
		}
	}
}

// cached 业务作用：读取未过期的正负结果并更新同一个 LRU 访问顺序。
// 参数说明：
// - id：已经批准的查询 ID。
// - now：当前单调时刻。
// 返回：找到有效条目时返回内容。ID 为零的内容代表仍有效的缺失；调用方持有查询锁。
func (s *schemaRegistryLookups) cached(id int32, now time.Time) (RegisteredSchema, bool) {
	element := s.entries[id]
	if element == nil {
		return RegisteredSchema{}, false
	}
	entry := element.Value.(schemaCacheEntry)
	if !entry.expires.After(now) {
		s.recent.Remove(element)
		delete(s.entries, id)
		return RegisteredSchema{}, false
	}
	s.recent.MoveToFront(element)
	return entry.schema, true
}

// completeSchemaLookup 业务作用：持有唯一实际查询责任直至 HTTP 退出，随后发布正负事实。
// 参数说明：
// - id：本轮已经登记的唯一查询 ID。
// - flight：等待此轮退出所使用的角色凭据。
// 返回：无返回值。有效结果或真实缺失可入缓存，关闭及其它失败不发布缓存。
func (r *ConfluentSchemaRegistry) completeSchemaLookup(id int32, flight *schemaLookupFlight) {
	lookups := &r.lookups
	defer lookups.active.Done()
	schema, err := r.fetchSchema(context.Background(), id)
	lookups.mu.Lock()
	defer lookups.mu.Unlock()
	if lookups.closed {
		// 关闭和缓存发布同锁排序，已经开始但迟到的真实应答不能重新填充缓存。
		schema, err = RegisteredSchema{}, ErrSchemaRegistryClosed
	} else if err == nil || errors.Is(err, ErrSchemaNotFound) {
		ttl := lookups.positiveTTL
		if err != nil {
			ttl = lookups.negativeTTL
		}
		entry := schemaCacheEntry{
			id:      id,
			schema:  schema,
			expires: time.Now().Add(ttl),
		}
		lookups.entries[id] = lookups.recent.PushFront(entry)
		if len(lookups.entries) > lookups.capacity {
			oldest := lookups.recent.Back()
			delete(lookups.entries, oldest.Value.(schemaCacheEntry).id)
			lookups.recent.Remove(oldest)
		}
	}
	delete(lookups.flights, id)
	flight.schema, flight.err = schema, err
	close(flight.done)
}

// PendingLookups 业务作用：观察当前等待 schema 查询的业务调用数。
// 参数说明: 无。
// 返回：包括同 ID 合并等待者的实际调用数，单个调用取消后即归还其等待额度。
func (r *ConfluentSchemaRegistry) PendingLookups() int {
	if r == nil || r.client == nil {
		return 0
	}
	r.lookups.mu.Lock()
	defer r.lookups.mu.Unlock()
	return r.lookups.pending
}

// InFlight 业务作用：观察仍承担实际 HTTP 责任的独立查询轮次及控制操作。
// 参数说明: 无。
// 返回：尚未确认退出的查询轮次和控制请求总数，与业务调用等待数独立。
func (r *ConfluentSchemaRegistry) InFlight() int {
	if r == nil || r.client == nil {
		return 0
	}
	r.lookups.mu.Lock()
	defer r.lookups.mu.Unlock()
	return len(r.lookups.flights) + r.lookups.controls
}

// Close 业务作用：同步停止 Registry 新准入并封闭缓存发布，等待已登记的实际 HTTP 请求退出。
// 参数说明：
// - ctx：本次关闭允许等待的期限。
// 返回：全部原 HTTP 责任和连接已退出时成功。等待超时可再次等待同一关闭过程。
func (r *ConfluentSchemaRegistry) Close(ctx context.Context) error {
	if r == nil || r.client == nil {
		return nil
	}
	if ctx == nil {
		return ErrSchemaRegistryConfig
	}
	r.StopAdmission()
	if err := waitDone(ctx, r.lookups.done); err != nil {
		return err
	}
	return r.lookups.closeErr
}

// StopAdmission 业务作用：立即撤销 Registry 的请求和缓存发布权限，并接管原 HTTP 调用的收尾。
// 参数说明: 无。
// 返回：无返回值；重复调用不创建新的关闭过程，实际退出由 Close 等待。
func (r *ConfluentSchemaRegistry) StopAdmission() {
	if r == nil || r.client == nil {
		return
	}
	lookups := &r.lookups
	lookups.mu.Lock()
	defer lookups.mu.Unlock()
	if !lookups.closed {
		// 先同锁关闭后续登记及缓存，再等待已经登记的原轮次，避免迟到的成功恢复旧定义。
		lookups.closed = true
		clear(lookups.entries)
		lookups.recent.Init()
		close(lookups.stopping)
		go r.drainSchemaRegistry()
	}
}

// drainSchemaRegistry 业务作用：让单一关闭过程持有实际查询和连接池直到退出。
// 参数说明: 无。
// 返回：无返回值。即使所有业务调用停止等待，物理 HTTP 生命周期仍由此过程负责。
func (r *ConfluentSchemaRegistry) drainSchemaRegistry() {
	lookups := &r.lookups
	lookups.active.Wait()
	if err := r.client.Close(context.Background()); err != nil {
		lookups.closeErr = ErrSchemaRegistryTransport
	}
	close(lookups.done)
}
