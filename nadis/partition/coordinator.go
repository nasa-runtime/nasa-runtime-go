package partition

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/semaphore"
)

// coordinator 统一归约分区状态；批次、历史任务和锁释放分别保留生命周期责任。

// ── claim 状态机 ──

type claimStateKind int

const (
	stateReady        claimStateKind = iota // 可进 `>` poll
	stateRecovering                         // 接管后收编残留 PEL（禁 `>`）
	stateInFlight                           // 已派发 worker，等 WorkFinished
	stateBackoff                            // 空轮冷流：到期再 poll
	stateRetryBackoff                       // 失败批次待重投（不持 permit）
	stateParked                             // 毒消息已 Park：停一切 poll
	stateProtected                          // 响应超出容量合同：保留 PEL，禁止后续读取、业务和确认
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
	// recoveringPEL 保留历史 PEL 屏障；每个有界批次结束后继续扫描，只有明确空轮才解除。
	recoveringPEL  bool
	recoveryActive bool
	reservation    *budgetLease
}

// workBatch 投给 worker 的一批消息（permit 随批移交，处理完归还）。
type workBatch struct {
	generation uint64
	records    []record
	// permit 全局背压预算（处理完 Release）。
	releasePermit func()
	reservation   *budgetLease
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
	kind eventKind
	p    uint32
	// holder 绑定产生该结果的具体任期，generation 只区分任期内的批次。
	holder      string
	generation  uint64
	outcome     workOutcomeKind
	ids         []string
	guard       *LockGuard
	n           int
	done        chan struct{}
	reservation *budgetLease
}

// ownerCtx 分区 owner 凭据（holder + 当前任期 counter）。
type ownerCtx struct {
	holder  string
	counter uint64
}

// PollCoordinator 管理一个分区组的消费运行时；使用方共享 New 返回的指针，不按值复制该 owner。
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
	budget       *semaphore.Weighted
	sourceBudget SourceBudget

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
	// workerWG 包含已失权或已从 slots 移除的 worker 与恢复任务，不能只根据当前分区表判断退出。
	workerWG sync.WaitGroup
	guardWG  sync.WaitGroup
	guardMu  sync.Mutex
	guards   map[*lockGuardState]*LockGuard

	lifecycleMu   sync.Mutex
	startupDone   chan struct{}
	startupCancel context.CancelFunc
	shutdownDone  chan struct{}
	closing       atomic.Bool

	// running 防重复 Start。
	started atomic.Bool
}

type sweepTicket struct {
	p          uint32
	holder     string
	generation uint64
}

// lockPrefix 业务作用: 提供运行时冻结的物理锁前缀。
// 参数说明: 无。
// 返回: 返回配置前缀，不在调用时重新解析来源。
func (c *PollCoordinator) lockPrefix() string {
	return c.cfg.LockPrefix
}

// cfgBatch 业务作用: 提供当前运行时单次读取的批量上限。
// 参数说明: 无。
// 返回: 返回构造时解析的 BatchSize。
func (c *PollCoordinator) cfgBatch() int {
	return c.cfg.BatchSize
}

// lockKeyFull 业务作用: 绑定分区编号到本来源的完整锁键。
// 参数说明:
//   - p: 物理分区编号。
//
// 返回: 返回配置前缀与组布局组成的 Redis 锁键。
func (c *PollCoordinator) lockKeyFull(p uint32) string {
	return lockFullKey(c.lockPrefix(), c.layout, p)
}

// snapshotClaimed 业务作用: 提供当前持有分区的并发安全观测副本。
// 参数说明: 无。
// 返回: 返回独立切片，不提供后续动作的持有证明。
func (c *PollCoordinator) snapshotClaimed() []uint32 {
	c.claimedMu.RLock()
	defer c.claimedMu.RUnlock()
	return append([]uint32(nil), c.claimed...)
}

// addClaimed 业务作用: 发布一个已建立的分区持有状态供后台协调观察。
// 参数说明:
//   - p: 已由 coordinator 接受的分区。
//
// 返回: 无返回值；向当前持有快照加入分区。
func (c *PollCoordinator) addClaimed(p uint32) {
	c.claimedMu.Lock()
	c.claimed = append(c.claimed, p)
	c.claimedMu.Unlock()
}

// removeClaimed 业务作用: 撤下已经失权或让出的分区观测状态。
// 参数说明:
//   - p: 需要移除的分区。
//
// 返回: 无返回值；不再将该分区计入当前配额，但不代表历史责任退出。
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

// clearClaimed 业务作用: 在消费退出时清空当前持有分区的观测状态。
// 参数说明: 无。
// 返回: 无返回值；不改变独立登记的 worker 与 guard 责任。
func (c *PollCoordinator) clearClaimed() {
	c.claimedMu.Lock()
	c.claimed = nil
	c.claimedMu.Unlock()
}

// putOwnerCtx 业务作用: 发布已取得任期凭据的管理操作资格。
// 参数说明:
//   - p: 任期所属分区。
//   - oc: 真实 holder 与 counter，不接受预占位凭据。
//
// 返回: 无返回值；管理操作后续仍需在远端提交点复验。
func (c *PollCoordinator) putOwnerCtx(p uint32, oc ownerCtx) {
	c.ownerCtxMu.Lock()
	c.ownerCtxs[p] = oc
	c.ownerCtxMu.Unlock()
}

// removeOwnerCtx 业务作用: 撤销一个分区的后续管理操作准入。
// 参数说明:
//   - p: 已失权或让出的分区。
//
// 返回: 无返回值；已发出的远端动作仍由其调用方保留结果责任。
func (c *PollCoordinator) removeOwnerCtx(p uint32) {
	c.ownerCtxMu.Lock()
	delete(c.ownerCtxs, p)
	c.ownerCtxMu.Unlock()
}

// hasOwnerCtx 业务作用: 判断本地是否仍登记该分区的管理资格。
// 参数说明:
//   - p: 目标分区。
//
// 返回: 登记存在返回 true；该判断不能替代远端 owner 校验。
func (c *PollCoordinator) hasOwnerCtx(p uint32) bool {
	c.ownerCtxMu.Lock()
	_, ok := c.ownerCtxs[p]
	c.ownerCtxMu.Unlock()
	return ok
}

// clearOwnerCtx 业务作用: 在最终消费退出时撤销全部分区的管理资格。
// 参数说明: 无。
// 返回: 无返回值；之后不能再构造本运行时的 owner 凭据。
func (c *PollCoordinator) clearOwnerCtx() {
	c.ownerCtxMu.Lock()
	c.ownerCtxs = make(map[uint32]ownerCtx)
	c.ownerCtxMu.Unlock()
}

// ownerFence 业务作用: 把稳定管理操作身份绑定到当前分区任期。
// 参数说明:
//   - p: 目标分区。
//   - operationID: 本次管理动作的稳定身份。
//
// 返回: 本地资格存在时返回远端条件转换凭据，否则返回 nil。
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

// requireOwnerForOp 业务作用: 为命令消费路径获取该操作的当前任期凭据。
// 参数说明:
//   - p: 目标分区。
//   - operationID: 命令携带的稳定操作身份。
//
// 返回: 有资格返回凭据；未登记或已失权返回所有权错误。
func (c *PollCoordinator) requireOwnerForOp(p uint32, operationID string) (*ownerLease, error) {
	of := c.ownerFence(p, operationID)
	if of == nil {
		return nil, errOwnership("分区 %d 非本节点持有(或锁已丢失)，管理命令交新 owner", p)
	}
	return of, nil
}

// requireOwnerDirect 业务作用: 从当前隔离状态派生直接管理动作身份并绑定任期。
// 参数说明:
//   - ctx: 隔离状态读取期限。
//   - p: 目标分区。
//
// 返回: 成功返回可供远端复验的凭据；读取失败或非 owner 返回错误。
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
