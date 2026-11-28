package nasecret_http

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"nasa/nabase/httpclient"
	"nasa/nasecret"
)

const maxRetiredTLSHTTPGenerations = 16

var (
	// ErrTLSHTTPClosed 表示原轮换客户端已经拒绝新的业务或准备责任。
	ErrTLSHTTPClosed = errors.New("nasecret-http: rotating client closed")
	// ErrTLSHTTPUseClosed 表示当前业务调用已经归还选定代次的借用。
	ErrTLSHTTPUseClosed = errors.New("nasecret-http: request scope closed")
	// ErrTLSHTTPRotationBusy 表示一次准备仍未结束，或已有太多代次等待实际排干。
	ErrTLSHTTPRotationBusy = errors.New("nasecret-http: TLS rotation capacity unavailable")
	// ErrTLSHTTPGeneration 表示直接提交的候选代次没有严格前进。
	ErrTLSHTTPGeneration = errors.New("nasecret-http: invalid next TLS generation")
)

// RotatingTLSHTTPClient 以原 SecretRotator 的两阶段合同发布新的 TLS 快照，并追踪旧代的实际责任。
type RotatingTLSHTTPClient struct {
	state *rotatingTLSHTTPState
}

type rotatingTLSHTTPState struct {
	config    TLSHTTPClientConfig
	ids       []string
	mu        sync.Mutex
	current   *tlsHTTPGeneration
	preparing bool
	retiring  int
	stopped   bool
	done      chan struct{}
	err       error
}

type tlsHTTPGeneration struct {
	snapshot *TLSHTTPClientSnapshot
	active   int
	retired  bool
}

// TLSHTTPRequestScope 固定一次同步业务的实际代次及调用句柄。
type TLSHTTPRequestScope struct {
	generation uint64
	client     httpclient.Client
}

type preparedTLSHTTPRotation struct {
	owner *rotatingTLSHTTPState
	next  *tlsHTTPGeneration
}

// NewRotatingTLSHTTPClient 业务作用：用初代材料启动可参与秘密轮换的 HTTPS 客户端，不先访问远端。
// 参数说明：
// - ctx：验证配置、材料并交付初代的总范围。
// - initial：第一代实际 TLS 材料。
// - config：固定的参与方、TLS 引用及请求期限。
// 返回：已经构造初代并可登记到 SecretRotator 的原 owner。失败不交付部分客户端。
func NewRotatingTLSHTTPClient(ctx context.Context, initial *nasecret.SecretSnapshot, config TLSHTTPClientConfig) (*RotatingTLSHTTPClient, error) {
	if config.Identity != nil {
		// 把两项引用同时冻结，宿主重赋配置不能将后续轮换指向另外的材料。
		identity := *config.Identity
		config.Identity = &identity
	}
	first, err := PrepareTLSHTTPClient(ctx, initial, config)
	if err != nil {
		return nil, err
	}
	var ids []string
	if config.Identity != nil {
		ids = append(ids, config.Identity.CertificateChain, config.Identity.PrivateKey)
	}
	if config.Trust != "" {
		ids = append(ids, config.Trust)
	}
	slices.Sort(ids)
	return &RotatingTLSHTTPClient{state: &rotatingTLSHTTPState{
		config:  config,
		ids:     slices.Compact(ids),
		current: &tlsHTTPGeneration{snapshot: first},
		done:    make(chan struct{}),
	}}, nil
}

// CurrentGeneration 业务作用：观察后续业务将使用的 HTTPS 代次。
// 参数说明: 无。
// 返回：现行代次，原客户端已关门或未构造时为零。
func (r *RotatingTLSHTTPClient) CurrentGeneration() uint64 {
	if r == nil || r.state == nil {
		return 0
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.current == nil {
		return 0
	}
	return state.current.snapshot.Generation()
}

// WatchedIDs 业务作用：给宿主交付会触发当前客户端重建的材料名称。
// 参数说明: 无。
// 返回：去重并按名称排序的独立副本。
func (r *RotatingTLSHTTPClient) WatchedIDs() []string {
	if r == nil || r.state == nil {
		return nil
	}
	return slices.Clone(r.state.ids)
}

// Participant 业务作用：将本客户端固定在一个 SecretRotator 的两阶段发布中。
// 参数说明: 无。
// 返回：确切参与方及独立依赖表，宿主在一个协调器中使用。零值返回不能登记的空描述。
func (r *RotatingTLSHTTPClient) Participant() nasecret.SecretRotationParticipant {
	if r == nil || r.state == nil {
		return nasecret.SecretRotationParticipant{}
	}
	state := r.state
	return nasecret.SecretRotationParticipant{
		ID:      state.config.ParticipantID,
		Secrets: r.WatchedIDs(),
		Prepare: state.prepare,
	}
}

// Use 业务作用：在整个同步业务期间固定原材料和 HTTP 池，允许轮换后已接纳业务继续用原证书。
// 参数说明：
// - ctx：当前借用的原范围，业务须继续用于实际请求。
// - action：同步业务，调用退出时归还代次，所取句柄不得继续开始新的请求。
// 返回：原业务结果、取消或关闭拒绝。关闭及轮换须等旧借用真实退出后才回收对应池。
func (r *RotatingTLSHTTPClient) Use(ctx context.Context, action func(TLSHTTPRequestScope) error) error {
	if r == nil || r.state == nil || ctx == nil || action == nil {
		return ErrTLSHTTPConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	state := r.state
	state.mu.Lock()
	if state.stopped {
		state.mu.Unlock()
		return ErrTLSHTTPClosed
	}
	generation := state.current
	// 选定代次与登记借用同锁进行，旧池退役不会与尚未接管的调用交错。
	generation.active++
	state.mu.Unlock()

	var active atomic.Bool
	active.Store(true)
	defer func() {
		// 先撤销已经交给调用者的句柄，再归还旧池责任，阻止晚到调用穿过结束边界。
		active.Store(false)
		state.release(generation)
	}()
	business, err := generation.snapshot.client.BorrowWithAdmission(func(context.Context) error {
		if !active.Load() {
			return ErrTLSHTTPUseClosed
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return action(TLSHTTPRequestScope{
		generation: generation.snapshot.Generation(),
		client:     *business,
	})
}

// Generation 业务作用：使一次业务操作读取其独立使用的实际材料代次。
// 参数说明: 无。
// 返回：当前业务范围捕获的原代次。
func (s TLSHTTPRequestScope) Generation() uint64 {
	return s.generation
}

// Client 业务作用：向业务交付保持本代所有权和借用期限的 HTTPS 句柄。
// 参数说明: 无。
// 返回：独立调用句柄，业务范围退出后拒绝新的发送。
func (s TLSHTTPRequestScope) Client() *httpclient.Client {
	client := s.client
	return &client
}

// prepare 业务作用：在协调器发布之前完整准备下一代 TLS 和 HTTP 池，保留当前业务使用的原材料。
// 参数说明：
// - ctx：协调器同一轮准备使用的预算。
// - candidate：同一候选代次的完整材料。
// 返回：仅 Commit 可交付给后续业务的私有候选。错误或异常归还准备责任及任何未交付池。
func (s *rotatingTLSHTTPState) prepare(ctx context.Context, candidate *nasecret.SecretSnapshot, _ []string) (nasecret.PreparedSecretRotation, error) {
	if ctx == nil || candidate == nil {
		return nil, ErrTLSHTTPConfig
	}
	desired := candidate.Snapshot().Generation
	if err := s.beginPreparation(desired); err != nil {
		return nil, err
	}
	var next *TLSHTTPClientSnapshot
	delivered := false
	defer func() {
		if !delivered {
			s.discardPreparation(next)
		}
	}()
	var err error
	next, err = PrepareTLSHTTPClient(ctx, candidate, s.config)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()
	if stopped {
		// 停止先取得资格，任何随后完成的实际候选只能被清理。
		return nil, ErrTLSHTTPClosed
	}
	delivered = true
	return &preparedTLSHTTPRotation{
		owner: s,
		next:  &tlsHTTPGeneration{snapshot: next},
	}, nil
}

// Commit 业务作用：发布准备完成的 TLS 客户端，使接下来的调用使用新代次。
// 参数说明: 无。
// 返回：无返回值。只进行本地发布，旧代继续等待原业务和物理连接退出。
func (p *preparedTLSHTTPRotation) Commit() {
	p.finish(true)
}

// Abort 业务作用：归还未被接纳的候选，保留当前 TLS 客户端。
// 参数说明: 无。
// 返回：无返回值。废弃池的物理关闭由原 owner 的收尾过程接管。
func (p *preparedTLSHTTPRotation) Abort() {
	p.finish(false)
}
