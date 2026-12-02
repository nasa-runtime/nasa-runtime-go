package nadisc

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

var (
	ErrConfig      = errors.New("nadisc: invalid observation configuration")
	ErrEvidence    = errors.New("nadisc: incomplete or invalid discovery evidence")
	ErrUnavailable = errors.New("nadisc: source temporarily unavailable")
	ErrAuthority   = errors.New("nadisc: source authority revoked")
	ErrExpired     = errors.New("nadisc: evidence expired")
	ErrSuperseded  = errors.New("nadisc: observation round superseded")
	ErrCandidate   = errors.New("nadisc: candidate no longer eligible")
	ErrClosed      = errors.New("nadisc: observation closed")
)

// Scope 固定一个发现环境与其中的逻辑服务。
type Scope struct {
	Qualifier string
	Service   string
}

// Policy 冻结证据寿命和单份完整集合的容量。
type Policy struct {
	MaxAge       time.Duration // 零值为 15 秒。
	StaleIfError time.Duration // 从最后完整观察起算，零值禁止故障宽限。
	MaxInstances int           // 零值为 1024。
	MaxBytes     int           // 零值为 1 MiB。
}

// EvidenceKind 区分静态、地址解析与后端健康事实。
type EvidenceKind uint8

const (
	EvidenceStatic EvidenceKind = iota + 1
	EvidenceAddress
	EvidenceBackendHealth
)

// Failure 指明一次不能生成完整集合的观察结局。
type Failure uint8

const (
	FailureTemporary Failure = iota + 1
	FailureAuthority
	FailureIncomplete
)

// Observation 管理同一作用域的顺序、有效期和发送资格。
type Observation struct {
	mu         sync.Mutex
	scope      Scope
	policy     Policy
	generation uint64
	issued     uint64
	applied    uint64
	sequence   uint64
	current    *snapshotData
	validUntil time.Time
	lastError  error
	closed     bool
	shared     *ownerQuota
}

// Refresh 是在读取外部事实前分配的单次发布凭据；较晚的结果可以撤销旧轮次。
type Refresh struct {
	owner      *Observation
	ctx        context.Context
	generation uint64
	order      uint64
}

// NewObservation 业务作用：固定唯一服务作用域及本地证据预算，便于多个协议在同一个资格边界观察与发送。
// 参数说明：
// - scope：调用方显式选定的环境和逻辑服务。
// - policy：最大证据年龄、查询失败宽限和快照容量，零值使用声明的默认策略。
// 返回：尚无可路由证据的观察槽，非法作用域或预算拒绝。不访问后端或启动轮询。
func NewObservation(scope Scope, policy Policy) (*Observation, error) {
	if !validIdentity(scope.Qualifier, 128) || !validIdentity(scope.Service, 512) {
		return nil, ErrConfig
	}
	policy, err := normalizePolicy(policy)
	if err != nil {
		return nil, err
	}
	return &Observation{
		scope:      scope,
		policy:     policy,
		generation: 1,
	}, nil
}

// normalizePolicy 业务作用：为直接观察和具名来源统一冻结证据寿命及容量。
// 参数说明：
// - policy：宿主提供的观察策略。
// 返回：经过缺省填充的有效策略；越界输入拒绝，不修改任何现有观察。
func normalizePolicy(policy Policy) (Policy, error) {
	if policy.MaxAge == 0 {
		policy.MaxAge = 15 * time.Second
	}
	if policy.MaxInstances == 0 {
		policy.MaxInstances = 1024
	}
	if policy.MaxBytes == 0 {
		policy.MaxBytes = 1 << 20
	}
	if policy.MaxAge < 0 || policy.MaxAge > time.Hour || policy.StaleIfError < 0 || policy.StaleIfError > time.Hour ||
		policy.MaxInstances < 0 || policy.MaxInstances > 4096 || policy.MaxBytes < 0 || policy.MaxBytes > 16<<20 {
		return Policy{}, ErrConfig
	}
	return policy, nil
}

// Begin 业务作用：给一次新外部读取登记有序资格，较早的迟到应答不能覆盖已经采用的后续证据。
// 参数说明：
// - ctx：此次读取开始前仍须有效的观察预算。
// 返回：固定本代的单次凭据。关闭、失去调用预算或编号耗尽时拒绝。
func (o *Observation) Begin(ctx context.Context) (Refresh, error) {
	if o == nil || ctx == nil {
		return Refresh{}, ErrConfig
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Refresh{}, err
	}
	if o.closed || o.generation == 0 || o.issued == ^uint64(0) {
		return Refresh{}, ErrClosed
	}
	o.issued++
	return Refresh{
		owner:      o,
		ctx:        ctx,
		generation: o.generation,
		order:      o.issued,
	}, nil
}

// AdvanceGeneration 业务作用：在后端身份变化时原子撤回全部旧发送资格和在途发布凭据。
// 参数说明: 无。
// 返回：换代后必须取得完整新证据才能重新发送。关闭或已经耗尽代次时拒绝。
func (o *Observation) AdvanceGeneration() error {
	if o == nil {
		return ErrConfig
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.generation == 0 || o.generation == ^uint64(0) {
		return ErrClosed
	}
	// 先撤回原证据，再授予新代查询编号，旧候选无权利用地址重用。
	o.shared.replaceSnapshot(o.current, nil)
	o.current = nil
	o.validUntil = time.Time{}
	o.lastError = ErrAuthority
	o.generation++
	o.issued, o.applied = 0, 0
	return nil
}

// Close 业务作用：按与发送共用的保护范围永久撤销该服务观察。
// 参数说明: 无。
// 返回：新读取、新发布和新发送全部关闭。已经提交的工作仍由提交方持有。
func (o *Observation) Close() {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	// 关闭首先撤销当前证据，不等待网络或终止已经受理的操作。
	o.closed = true
	o.shared.replaceSnapshot(o.current, nil)
	o.current = nil
	o.validUntil = time.Time{}
}

// Snapshot 业务作用：读取当时可用的完整证据，之后的发送仍通过原观察槽复验。
// 参数说明：
// - ctx：包含本次读取期限的上下文。
// - strict：为 true 时拒绝任何最近查询失败，无故障宽限。
// 返回：当前集合、观察等级和绝对期限。空集合可能是权威结果；失败交付相应错误。
func (o *Observation) Snapshot(ctx context.Context, strict bool) (Snapshot, error) {
	return o.snapshot(ctx, strict, true)
}

// snapshot 业务作用：在同一锁内读取证据，外部快照另外保留原共享额度。
// 参数说明：
// - ctx：读取预算。
// - strict：要求最近一轮成功。
// - retain：是否向调用者交付可长期保留的快照。
// 返回：有效证据或原失败。仅内部检查时不增加外部保留责任。
func (o *Observation) snapshot(ctx context.Context, strict, retain bool) (Snapshot, error) {
	if o == nil || ctx == nil {
		return Snapshot{}, ErrConfig
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	if err := o.checkLocked(time.Now(), strict); err != nil {
		return Snapshot{}, err
	}
	var retention *snapshotRetention
	if retain && o.shared != nil {
		retention = o.current.retain(o.shared)
	}
	return Snapshot{
		owner:      o,
		data:       o.current,
		retention:  retention,
		revision:   o.sequence,
		Scope:      o.scope,
		Generation: o.generation,
		Sequence:   o.sequence,
		ObservedAt: o.current.observedAt,
		ValidUntil: o.validUntil,
		Evidence:   o.current.evidence,
	}, nil
}

// SubmitIfCurrent 业务作用：以同一保护范围同步复验候选与撤权状态，只提交一次本地发送责任。
// 参数说明：
// - ctx：原业务调用的总期限。
// - candidate：从原观察槽完整证据取得的候选。
// - strict：为 true 时禁止查询失败后的异常宽限。
// - submit：只登记不可阻塞的工作，不执行 I/O 或重入发现接口。
// 返回：只有资格仍有效时才调用一次 submit。提交错误由调用者裁决，成功发生在本地受理阶段。
func (o *Observation) SubmitIfCurrent(ctx context.Context, candidate Candidate, strict bool, submit func() error) error {
	if o == nil || ctx == nil || submit == nil {
		return ErrConfig
	}
	if candidate.owner != o || candidate.record == nil {
		return ErrCandidate
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := o.checkLocked(time.Now(), strict); err != nil {
		return err
	}
	// 只有仍在本代观察中的原完整事实可以登记发送，同址重建无法沿用旧成员凭据。
	if o.current.members[candidate.record.instance.ID] != candidate.record {
		return ErrCandidate
	}
	return submit()
}

// checkLocked 业务作用：让读取和发送共用原完整证据的新鲜度、错误宽限与关闭语义。
// 参数说明：
// - now：在观察锁内读取的单调时刻。
// - strict：是否拒绝任意查询错误。
// 返回：当前证据可用时成功。调用方须持有观察锁；读取不会延长证据寿命。
func (o *Observation) checkLocked(now time.Time, strict bool) error {
	if o.closed || o.generation == 0 {
		return ErrClosed
	}
	if strict && o.lastError != nil {
		return o.lastError
	}
	if o.current == nil {
		if o.lastError != nil {
			return o.lastError
		}
		return ErrEvidence
	}
	if !o.validUntil.IsZero() && !now.Before(o.validUntil) {
		return ErrExpired
	}
	return nil
}

// validIdentity 业务作用：约束单个来源、服务或实例身份文本的边界。
// 参数说明：
// - value：保留原有拼写的标识。
// - limit：该标识的最大字节数。
// 返回：非空、合法 UTF-8 且无首尾空白和控制字符时为 true。
func validIdentity(value string, limit int) bool {
	return len(value) != 0 && len(value) <= limit && utf8.ValidString(value) && strings.TrimSpace(value) == value && !strings.ContainsFunc(value, unicode.IsControl)
}
