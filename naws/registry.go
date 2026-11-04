// ============================================================================
// ws/registry.go —— 会话反查表。对照 Rust ws/src/session.rs 的 SessionRegistry(§11.6)。
//
// 【registry 两大地道-Go 难点】
//  1. check-and-insert 原子性 + 指针相等替代 ptr_eq:
//     Rust 用 dashmap 单 shard 写锁 + Arc::ptr_eq 做"该 ID 的权威条目确实是这个 Arc"的身份校验。
//     Go **不用 sync.Map**(它只有 LoadOrStore 之类单点原子,无法把"检查 closed → 校验同 ID 身份
//     → 插入 → 更新二级索引"组合成一个临界区)。身份用 `==`(*Session 指针相等)替代 Arc::ptr_eq——
//     Go 指针就是对象身份,两个同 ID 不同 *Session 的指针必不等。
//  2. presence 版本快照:by_group 的 0/1 跃迁判定 + 版本号自增 + 非空群集合更新,全在同一把锁内
//     完成,FULL 快照只读一次即天然一致(无 seqlock 重试)。
//
// 【Phase 2 分片锁(对照 Java DefaultSessionRegistry 的 ConcurrentHashMap lock-striping)】
//  早期用一把 registry.mu 覆盖全部 map,高并发下 ByID/byIDArc(纯读热点)与 register/广播互相阻塞。
//  本版按职责拆锁,**关键正确性前提**:所有 registry 变更方法都在调用方持 session.lifecycle 锁时调用
//  (锁序恒为 lifecycle→registry),且同一 Session 的跨方法一致性由其 lifecycle 锁保证——故 registry
//  内部各方法只需各自原子即可拆锁:
//    - byID:**32 路分片**,FNV-1a(sessionId) 选片,每片 sync.RWMutex。ByID/byIDArc/isAuthoritative
//      纯读走 RLock,register/unregister 走该片写锁。不同会话落不同片 → 反查热点不再全局争锁。
//    - byUID/byEndpoint:secondaryMu(RWMutex)。
//    - byGroup + presence(version/groups):groupMu(RWMutex)。二者**刻意耦合同锁**——0/1 跃迁与
//      版本自增必须原子,PresenceSnapshot 一次读即一致(审查 R6/R7 P1 不变)。
//    - groupChange hook:atomic.Pointer,读写无锁。
//  **统一锁序 shard → secondaryMu → groupMu**(任何方法都不反向),无环 → 无死锁。
//
// registry↔session 互指用裸指针,GC 免破环(无 Arc/Weak)。公共 API 签名与语义一律不变。
// ============================================================================

package naws

import (
	"sync"
	"sync/atomic"
)

// numShards byID 分片数(2 的幂,便于用掩码取片)。16/32 在万级连接下均可显著降争用,取 32。
const numShards = 32

// shardMask = numShards-1,FNV-1a 哈希后按位与取片号(numShards 为 2 的幂时等价取模)。
const shardMask = numShards - 1

// FNV-1a 64bit 常量(内联实现,对 sessionId 字符串零分配求哈希;不引 hash/fnv 以免 hasher 逃逸)。
const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

// shardIndex 对 sessionId 做 FNV-1a → 片号。纯整数循环,无堆分配。
func shardIndex(id string) uint32 {
	h := uint64(fnvOffset64)
	for i := 0; i < len(id); i++ {
		h ^= uint64(id[i])
		h *= fnvPrime64
	}
	return uint32(h) & shardMask
}

// idShard byID 的一个分片:独立读写锁 + 该片的 id→*Session 子表。
type idShard struct {
	mu sync.RWMutex
	m  map[string]*Session
}

// GroupChangeHook 群成员 0/1 跃迁回调(集群装配时注入,把变化即时广播为增量 presence)。
// 第三参为该次跃迁的单调版本(presence_seq):接收端按 (node,group) 做 LWW 去旧(审查 R5#3)。
// 对照 Rust type GroupChangeHook = Arc<dyn Fn(&str, GroupDelta, i64)>。Go 用函数类型字段。
type GroupChangeHook func(group string, delta GroupDelta, version int64)

// groupVersion 一次 Lost 跃迁的 (群, 版本)。unregister 收集后锁外发 hook。
type groupVersion struct {
	group   string
	version int64
}

// SessionRegistry 会话反查表。by_id 唯一权威表持 *Session;其余索引只存 SessionId(§11.6)。
// 对照 Rust struct SessionRegistry。锁结构见文件头【Phase 2 分片锁】。
type SessionRegistry struct {
	// byID:32 路分片权威表。check-and-insert / 身份删除在单片写锁内原子完成。
	shards [numShards]idShard

	// 二级索引:uid/endpoint → set(sessionId)。register/unregister 写,IDsBy* 读。
	secondaryMu sync.RWMutex
	byUID       map[string]map[string]struct{} // uid → set(sessionId)
	byEndpoint  map[string]map[string]struct{} // endpoint → set(sessionId)

	// 群索引 + presence 真相:**同一把 groupMu**,使 0/1 跃迁与版本自增原子,
	// FULL 一次读即一致(审查 R6/R7 P1)。
	groupMu         sync.RWMutex
	byGroup         map[string]map[string]struct{} // group → set(sessionId)
	presenceVersion int64
	presenceGroups  map[string]struct{}

	// groupChange 群 0/1 跃迁回调(集群增量 presence;非集群部署为 nil)。无锁读写。
	groupChange atomic.Pointer[GroupChangeHook]
}

// NewSessionRegistry 构造。对照 Rust SessionRegistry::new。
func NewSessionRegistry() *SessionRegistry {
	r := &SessionRegistry{
		byUID:          make(map[string]map[string]struct{}),
		byEndpoint:     make(map[string]map[string]struct{}),
		byGroup:        make(map[string]map[string]struct{}),
		presenceGroups: make(map[string]struct{}),
	}
	for i := range r.shards {
		r.shards[i].m = make(map[string]*Session)
	}
	return r
}

// shardFor 取 sessionId 所属分片。
func (r *SessionRegistry) shardFor(id string) *idShard {
	return &r.shards[shardIndex(id)]
}

// register 注册会话。在 registry 分片写锁内 + lifecycle 锁内完成"检查并插入"的原子协议(审查 R9 P1):
//   - 已 closed 的 session 拒绝;
//   - byID:Vacant 才插入;Occupied 仅当**指针相等**(同一 *Session)视为幂等,否则冲突返回 false;
//   - 二级索引(uid/endpoint)只在确认本 Session 成为权威条目后才更新。
//
// 返回 false 表示注册被拒,调用方须据此关闭该连接。包级私有(后续 server 轮次调用)。
//
// 锁序约定:**先 session.lifecycle 后 registry 分片锁**(与 cleanup 一致),避免死锁。
// 片内仍持锁时再取 secondaryMu(shard→secondary 顺序),保证 byID 写**先于**二级索引写(读侧据此
// 见到 byUID 含某 id 时 byID 必已含之)。
func (r *SessionRegistry) register(s *Session) bool {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	if s.IsClosed() {
		return false
	}
	sh := r.shardFor(s.id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if existing, ok := sh.m[s.id]; ok {
		if existing != s {
			return false // 同 ID 不同 Session → 冲突
		}
		// 幂等:已是自己,继续确保二级索引。
	} else {
		sh.m[s.id] = s
	}
	// 确认权威后再更新二级索引。这些字段在握手期已设好,读它们走 once 锁。
	uid := s.UID()
	ep := s.Endpoint()
	if uid != "" || ep != "" {
		r.secondaryMu.Lock()
		if uid != "" {
			addToIndex(r.byUID, uid, s.id)
		}
		if ep != "" {
			addToIndex(r.byEndpoint, ep, s.id)
		}
		r.secondaryMu.Unlock()
	}
	return true
}

// isAuthoritative 权威表中该 ID 是否就是本 *Session(指针相等替代 Arc::ptr_eq)。
// 须在 session.lifecycle 锁内调用(join_group 用)。分片读锁。
func (r *SessionRegistry) isAuthoritative(s *Session) bool {
	sh := r.shardFor(s.id)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.m[s.id] == s
}

// unregisterLocked 统一清理。**仅供 Session.cleanup(已持 lifecycle 锁)调用**——不对外暴露,
// 杜绝并发 unregister 绕过生命周期锁制造幽灵桶(审查 R6 P1)。返回需锁外触发的 Lost 跃迁。
//
// **按指针身份删除**(审查 R9 P1):仅当权威条目确实是本 Session 时才回收——否则一个注册失败的
// 同 ID Session B 调 cleanup 会误删有效的 A。
//
// **删除顺序**(审查 R12 P1):全程持该片写锁;先确认身份但**保留 byID 权威条目**,在 old 仍占 byID
// 时清二级索引/群索引——此刻同 ID 的新 Session register 会阻塞在同一片写锁、待本方法释放后才见
// Vacant;索引全清后**最后**才按指针身份摘 byID。片内取 secondaryMu / groupMu 均顺锁序(shard→…)。
func (r *SessionRegistry) unregisterLocked(s *Session) []groupVersion {
	sh := r.shardFor(s.id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	// 1) 确认权威身份(不删 byID):old 仍占位 → 新同 ID Session 此刻阻塞在本片写锁。
	if sh.m[s.id] != s {
		return nil // 不是权威条目 → 不回收任何索引
	}
	// 2) old 仍在 byID 期间清二级索引(只会删到 old 自己的条目)。
	uid := s.UID()
	ep := s.Endpoint()
	if uid != "" || ep != "" {
		r.secondaryMu.Lock()
		if uid != "" {
			removeFromIndex(r.byUID, uid, s.id)
		}
		if ep != "" {
			removeFromIndex(r.byEndpoint, ep, s.id)
		}
		r.secondaryMu.Unlock()
	}
	var lost []groupVersion
	if groups := s.Groups(); len(groups) > 0 {
		r.groupMu.Lock()
		for _, g := range groups {
			if v, ok := r.groupRemoveLockedInner(g, s.id); ok {
				lost = append(lost, groupVersion{group: g, version: v})
			}
		}
		r.groupMu.Unlock()
	}
	// 3) 最后按指针身份摘除权威条目(此后新同 ID Session 才能注册)。
	if sh.m[s.id] == s {
		delete(sh.m, s.id)
	}
	return lost
}

// ── 对外只读查询 ──

// ByID 按 ID 取**受控句柄**(对外只读视图)。不返回 *Session——否则业务可借此绕过收口(审查 R16 P0)。
// 分片读锁:不同会话查询互不阻塞。
func (r *SessionRegistry) ByID(id string) (*SessionHandle, bool) {
	sh := r.shardFor(id)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	if s, ok := sh.m[id]; ok {
		return newSessionHandle(s), true
	}
	return nil, false
}

// byIDArc 框架内部:取 *Session(fan-out / 生命周期)。对照 Rust by_id_arc。分片读锁。
func (r *SessionRegistry) byIDArc(id string) (*Session, bool) {
	sh := r.shardFor(id)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	s, ok := sh.m[id]
	return s, ok
}

func (r *SessionRegistry) IDsByUID(uid string) []string {
	r.secondaryMu.RLock()
	defer r.secondaryMu.RUnlock()
	return indexKeys(r.byUID, uid)
}

func (r *SessionRegistry) IDsByEndpoint(ep string) []string {
	r.secondaryMu.RLock()
	defer r.secondaryMu.RUnlock()
	return indexKeys(r.byEndpoint, ep)
}

func (r *SessionRegistry) IDsByGroup(g string) []string {
	r.groupMu.RLock()
	defer r.groupMu.RUnlock()
	return indexKeys(r.byGroup, g)
}

// LocalGroups 本地有成员的 group 列表(集群 presence 广播用)。
func (r *SessionRegistry) LocalGroups() []string {
	r.groupMu.RLock()
	defer r.groupMu.RUnlock()
	out := make([]string, 0, len(r.byGroup))
	for g, set := range r.byGroup {
		if len(set) > 0 {
			out = append(out, g)
		}
	}
	return out
}

// PresenceSnapshot 全量 presence 快照:返回 (版本, 本地群集合),二者天然一致——同 groupMu 内读一次。
// 一次完成、有界,不被高 churn 的无关热点群饿死(审查 R7 P1)。对照 Rust presence_snapshot。
func (r *SessionRegistry) PresenceSnapshot() (int64, []string) {
	r.groupMu.RLock()
	defer r.groupMu.RUnlock()
	groups := make([]string, 0, len(r.presenceGroups))
	for g := range r.presenceGroups {
		groups = append(groups, g)
	}
	return r.presenceVersion, groups
}

// Len 当前会话总数。逐片读锁累加(片号固定,会话不跨片移动);按片号升序取锁,无死锁。
func (r *SessionRegistry) Len() int {
	n := 0
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.RLock()
		n += len(sh.m)
		sh.mu.RUnlock()
	}
	return n
}

func (r *SessionRegistry) IsEmpty() bool { return r.Len() == 0 }

// ── 群索引内部操作(均在 groupMu 锁内) ──

// setGroupChangeHook 注入群 0/1 跃迁回调(集群装配时调)。包级私有(审查 R16 P0)。无锁(atomic)。
func (r *SessionRegistry) setGroupChangeHook(hook GroupChangeHook) {
	r.groupChange.Store(&hook)
}

// fireGroupChange 仅发 hook(版本已在锁内取好)。无锁读 hook 指针,慢 I/O 不占任何 registry 锁。
func (r *SessionRegistry) fireGroupChange(group string, delta GroupDelta, version int64) {
	if hook := r.groupChange.Load(); hook != nil {
		(*hook)(group, delta, version)
	}
}

// bumpPresenceInner 锁内原子更新「版本 +1 且增/删群」,返回新版本。**调用方须已持 groupMu 写锁**
// ——同一锁内串行化跃迁,版本顺序 == 真实状态变更顺序(审查 R6 P0),且 version 与 groups 一起
// 更新,FULL 一次读即一致(审查 R7 P1)。
func (r *SessionRegistry) bumpPresenceInner(group string, present bool) int64 {
	r.presenceVersion++
	if present {
		r.presenceGroups[group] = struct{}{}
	} else {
		delete(r.presenceGroups, group)
	}
	return r.presenceVersion
}

// groupInsertLocked 在 groupMu 写锁内:插入 id;0→1 跃迁则取版本号。返回 (version, true) 即跃迁。
// 由 Session.JoinGroup 在持有 session.lifecycle 锁时调用。对照 Rust group_insert_locked。
func (r *SessionRegistry) groupInsertLocked(group, id string) (int64, bool) {
	r.groupMu.Lock()
	defer r.groupMu.Unlock()
	set := r.byGroup[group]
	wasEmpty := len(set) == 0
	if set == nil {
		set = make(map[string]struct{})
		r.byGroup[group] = set
	}
	set[id] = struct{}{}
	if wasEmpty {
		return r.bumpPresenceInner(group, true), true
	}
	return 0, false
}

// groupRemoveLocked 在 groupMu 写锁内:移除 id;1→0 跃迁则取号并删空桶。对照 Rust group_remove_locked。
// 由 Session.LeaveGroup 调用(单独取 groupMu)。
func (r *SessionRegistry) groupRemoveLocked(group, id string) (int64, bool) {
	r.groupMu.Lock()
	defer r.groupMu.Unlock()
	return r.groupRemoveLockedInner(group, id)
}

// groupRemoveLockedInner 假定调用方已持 groupMu 写锁(unregisterLocked / groupRemoveLocked 复用)。
func (r *SessionRegistry) groupRemoveLockedInner(group, id string) (int64, bool) {
	set, ok := r.byGroup[group]
	if !ok {
		return 0, false
	}
	delete(set, id)
	if len(set) == 0 {
		delete(r.byGroup, group)
		return r.bumpPresenceInner(group, false), true
	}
	return 0, false
}

// ── 二级索引 set 操作 helper ──

func addToIndex(m map[string]map[string]struct{}, key, id string) {
	set := m[key]
	if set == nil {
		set = make(map[string]struct{})
		m[key] = set
	}
	set[id] = struct{}{}
}

func removeFromIndex(m map[string]map[string]struct{}, key, id string) {
	if set, ok := m[key]; ok {
		delete(set, id)
		if len(set) == 0 {
			delete(m, key)
		}
	}
}

func indexKeys(m map[string]map[string]struct{}, key string) []string {
	set, ok := m[key]
	if !ok {
		return nil
	}
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	return out
}
