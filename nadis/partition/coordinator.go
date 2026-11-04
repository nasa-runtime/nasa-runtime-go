package partition

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/semaphore"
)

// coordinator.go —— 单分区组运行时 PollCoordinator（对照 Rust runtime/GroupRuntime + coordinator.rs）。
//
// 不变量（每条对应 Rust 文档审定结论）：
//  1. 串行：同分区同时最多一个在途批次（worker mailbox 容量 1，generation 过滤迟到事件）；
//  2. 背压：拉取前 batch permit（Semaphore=InflightMax）；拿不到的 Ready 分区本轮不拉，消息留 Redis；
//  3. NOBLOCK 合批：所有 Ready 分区一条多 stream XREADGROUP（非阻塞）；
//  4. fencing：业务调用前 + ACK 前 holds 双检查（V1）/ V2 fenced ACK Lua；Unknown/Lost 不 ACK；
//  5. 失败重投走 PEL：HandlerFailed → RetryBackoff，到期先拿 permit 再走 retry-op CAS 重投；
//  6. 再平衡：心跳 ZADD → 清过期 → fair=ceil(count/alive)；欠额 tryLock 抢占、超额释放后 wake；
//  7. 停机：先停后台任务（持锁期内）→ 关 coordinator drain → 逐分区 unlock → 摘心跳 → wake。
//
// Rust→Go：tokio mpsc→chan、CancellationToken→context、Semaphore→x/sync/semaphore、
// JoinHandle/abort→goroutine+WaitGroup（不强杀，靠 ctx 取消 + lease 兜底）。

// ── claim 状态机 ──

type claimStateKind int

const (
	stateReady        claimStateKind = iota // 可进 `>` poll
	stateRecovering                         // 接管后收编残留 PEL（禁 `>`）
	stateInFlight                           // 已派发 worker，等 WorkFinished
	stateBackoff                            // 空轮冷流：到期再 poll
	stateRetryBackoff                       // 失败批次待重投（不持 permit）
	stateParked                             // 毒消息已 Park：停一切 poll
)

// claimSlot 一个被本节点持有的分区（coordinator 独占写）。
type claimSlot struct {
	state claimStateKind
	guard *LockGuard
	// workCh 串行 worker 投递口（容量 1）。
	workCh chan workBatch
	// workerCancel 取消 worker（release/停机）。
	workerCancel context.CancelFunc
	workerDone   chan struct{}
	// generation 本地单调代数（每次进 InFlight 自增；WorkFinished 须带相同值）。
	generation uint64
	// retryAttempt 连续失败计数（Acked 清零）。
	retryAttempt uint32
	// stamp 本任期 fencing stamp（V2；nil=JavaV1）。
	stamp *fencingStamp
	// recovering/retry 字段
	retryIDs []string
	until    time.Time
	parkID   string
	// recoveryCancel 收编协程取消（让出/停机时一并取消）。
	recoveryCancel context.CancelFunc
	recoveryDone   chan struct{}
}

// workBatch 投给 worker 的一批消息（permit 随批移交，处理完归还）。
type workBatch struct {
	generation uint64
	records    []record
	// permit 全局背压预算（处理完 Release）。
	releasePermit func()
}

// workOutcomeKind worker → coordinator 终态。
type workOutcomeKind int

const (
	outcomeAcked         workOutcomeKind = iota // 全批已 fenced ACK
	outcomeFailed                               // handler/decode 失败：ids 留 PEL 转 RetryBackoff
	outcomeLostOwnership                        // fencing 判定所有权丢失
)

// eventKind coordinator 统一事件。
type eventKind int

const (
	evWorkFinished eventKind = iota
	evClaimAcquired
	evRecoveryFinished
	evOrphansClaimed
	evReleaseExcess
	evParkResolved
	evShutdown
)

type event struct {
	kind       eventKind
	p          uint32
	generation uint64
	outcome    workOutcomeKind
	ids        []string
	guard      *LockGuard
	n          int
	done       chan struct{}
}

// ownerCtx 分区 owner 凭据（holder + 当前任期 counter）。
type ownerCtx struct {
	holder  string
	counter uint64
}

// PollCoordinator 一个分区组的全部运行时（对照 Rust GroupRuntime）。
type PollCoordinator struct {
	client redis.UniversalClient
	lock   Locker
	layout KeyLayout
	count  uint32
	cfg    PartitionCfg
	nodeID string

	// eventCh coordinator 事件入口（publish 不经此）。
	eventCh chan event
	// cancel coordinator 停机（drain）；bgCancel 后台任务停机（先于 cancel，持锁期内停副作用）。
	cancel   context.CancelFunc
	cancelCh <-chan struct{}
	bgCancel context.CancelFunc
	bgCtx    context.Context

	// budget 全局批次预算（InflightMax）。
	budget *semaphore.Weighted

	// handlers (topic,event) → handler（start 一次性注入，此后只读）。
	handlers map[handlerKey]Handler

	// fenceMeta V2 fencing 运行参数（RustV2 才有）。
	fenceMeta *fenceMeta

	// claimed 诊断：当前持有分区列表（coordinator 维护副本）。
	claimedMu sync.RWMutex
	claimed   []uint32

	// ownerCtx 分区 owner 凭据（管理路径据此构造 owner-fenced 凭据）。
	ownerCtxMu sync.Mutex
	ownerCtxs  map[uint32]ownerCtx

	// sweepable sweep 票据（只对 Ready/Backoff 分区，带 generation）。
	sweepableMu sync.Mutex
	sweepable   []sweepTicket

	// rebalanceMu single-flight 守卫。
	rebalanceMu sync.Mutex

	pubSeq    atomic.Uint64
	rrCounter atomic.Uint64

	// bgWG 后台任务等待组；coordWG coordinator 等待组。
	bgWG    sync.WaitGroup
	coordWG sync.WaitGroup

	// running 防重复 Start。
	started atomic.Bool
}

type sweepTicket struct {
	p          uint32
	generation uint64
}

// lockPrefix 本组锁前缀（resolve 后存于 cfg.LockPrefix）。
func (c *PollCoordinator) lockPrefix() string { return c.cfg.LockPrefix }

func (c *PollCoordinator) cfgBatch() int { return c.cfg.BatchSize }

// lockKeyFull 分区锁完整 key（fenced Lua 用）。
func (c *PollCoordinator) lockKeyFull(p uint32) string {
	return lockFullKey(c.lockPrefix(), c.layout, p)
}

// snapshotClaimed 诊断：当前持有分区（拷贝）。
func (c *PollCoordinator) snapshotClaimed() []uint32 {
	c.claimedMu.RLock()
	defer c.claimedMu.RUnlock()
	return append([]uint32(nil), c.claimed...)
}

func (c *PollCoordinator) addClaimed(p uint32) {
	c.claimedMu.Lock()
	c.claimed = append(c.claimed, p)
	c.claimedMu.Unlock()
}

func (c *PollCoordinator) removeClaimed(p uint32) {
	c.claimedMu.Lock()
	out := c.claimed[:0]
	for _, x := range c.claimed {
		if x != p {
			out = append(out, x)
		}
	}
	c.claimed = out
	c.claimedMu.Unlock()
}

func (c *PollCoordinator) clearClaimed() {
	c.claimedMu.Lock()
	c.claimed = nil
	c.claimedMu.Unlock()
}

func (c *PollCoordinator) putOwnerCtx(p uint32, oc ownerCtx) {
	c.ownerCtxMu.Lock()
	c.ownerCtxs[p] = oc
	c.ownerCtxMu.Unlock()
}

func (c *PollCoordinator) removeOwnerCtx(p uint32) {
	c.ownerCtxMu.Lock()
	delete(c.ownerCtxs, p)
	c.ownerCtxMu.Unlock()
}

func (c *PollCoordinator) hasOwnerCtx(p uint32) bool {
	c.ownerCtxMu.Lock()
	_, ok := c.ownerCtxs[p]
	c.ownerCtxMu.Unlock()
	return ok
}

func (c *PollCoordinator) clearOwnerCtx() {
	c.ownerCtxMu.Lock()
	c.ownerCtxs = make(map[uint32]ownerCtx)
	c.ownerCtxMu.Unlock()
}

// ownerFence 构造分区 owner-fenced 转换凭据（非 owner → nil）。
func (c *PollCoordinator) ownerFence(p uint32, operationID string) *ownerLease {
	c.ownerCtxMu.Lock()
	oc, ok := c.ownerCtxs[p]
	c.ownerCtxMu.Unlock()
	if !ok {
		return nil
	}
	fenceKeyStr, round, nonce := "", uint64(0), ""
	if c.fenceMeta != nil {
		fenceKeyStr = fenceKey(c.layout)
		round = c.fenceMeta.round
		nonce = c.fenceMeta.nonce
	}
	return &ownerLease{
		partition:   p,
		operationID: operationID,
		holder:      oc.holder,
		lockKey:     c.lockKeyFull(p),
		fenceKey:    fenceKeyStr,
		round:       round,
		nonce:       nonce,
		counter:     oc.counter,
	}
}

// requireOwnerForOp command 路径用命令稳定 op 构造凭据。
func (c *PollCoordinator) requireOwnerForOp(p uint32, operationID string) (*ownerLease, error) {
	of := c.ownerFence(p, operationID)
	if of == nil {
		return nil, errOwnership("分区 %d 非本节点持有(或锁已丢失)，管理命令交新 owner", p)
	}
	return of, nil
}

// requireOwnerDirect direct API 的 owner 凭据（op_id 稳定派生自 (p, park_id)，崩溃重入同 op 续作）。
func (c *PollCoordinator) requireOwnerDirect(ctx context.Context, p uint32) (*ownerLease, error) {
	parkID, err := hgetStr(ctx, c.client, markerKey(c.layout, p), "park_id")
	if err != nil {
		return nil, err
	}
	var opID string
	if parkID != nil && *parkID != "" {
		opID = "direct:" + itoa(uint64(p)) + ":" + *parkID
	} else {
		opID = "op-" + randToken()
	}
	of := c.ownerFence(p, opID)
	if of == nil {
		return nil, errOwnership("分区 %d 非本节点持有(或锁已丢失)，管理操作交新 owner", p)
	}
	return of, nil
}
