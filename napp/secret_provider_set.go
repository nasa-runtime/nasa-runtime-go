package napp

import (
	"context"
	"log/slog"
	"sync"

	"nasa/nasecret"
)

// SecretProviderSet 拥有一次Build创建的全部adapter；注册表和已绑定分片共享同一个不可重开的准入门禁。
// Close只排干Provider.Read及其终态，宿主仍须先停止和等待依赖它的完整材料解析工作。
type SecretProviderSet struct {
	state *secretProviderSetState
}

type secretProviderSetState struct {
	mu         sync.Mutex
	registry   *nasecret.ProviderRegistry
	owned      []*nasecret.VaultKV2Provider
	capacity   int
	active     int
	closing    bool
	announced  bool
	finalizing bool
	closed     bool
	closeErr   error
	done       chan struct{}
}

type ownedSecretProvider struct {
	state   *secretProviderSetState
	adapter *nasecret.VaultKV2Provider
}

// SecretProviderSetState 只描述集合规模与真实读取责任，不包含目标、引导凭据或材料。
type SecretProviderSetState struct {
	// Providers 是该集合创建的adapter数量，关闭后保留该计数。
	Providers int
	// Active 包含准入后尚未进入adapter的调用、HTTP、响应关闭及adapter读取终态日志。
	Active int
	// Capacity 是所有provider共用的真实在途上限。
	Capacity int
	// Closing 表示全部包装器已停止新读取，旧绑定不能绕过。
	Closing bool
	// Closed 表示全部adapter物理退役；Close仍须等待集合最终日志及完成信号。
	Closed bool
}

// Registry 业务作用：提供集合的固定注册能力，让宿主进一步授予消费者确切(provider,key)组合。
// 参数说明: 无。
// 返回：独立注册表句柄，替换返回的变量不改变集合；nil或零值返回nil，关闭后仍可绑定但新读取均被拒绝。
func (s *SecretProviderSet) Registry() *nasecret.ProviderRegistry {
	if s == nil || s.state == nil || s.state.registry == nil {
		return nil
	}
	frozen := *s.state.registry
	return &frozen
}

// Read 业务作用：在集合统一准入与总容量下执行一次adapter读取，旧绑定不能在集合退役后继续使用token。
// 参数说明：
// - ctx：原调用预算，adapter只可缩短，不与集合Close等待预算互相替换。
// - key：固定绑定中的Vault path#field，adapter负责协议校验。
// - maximum：该分片允许的剩余编码字节，adapter负责完整响应与字段门禁。
// 返回：成功缓冲独占移交；异常或最后使用者退役日志失败时清除未交付缓冲，不提前归还真实责任。
func (p *ownedSecretProvider) Read(ctx context.Context, key string, maximum int) (result []byte, err error) {
	acquired, normal, delivered := false, false, false
	defer func() {
		defer func() {
			if !delivered {
				clearProviderBytes(result)
			}
		}()
		if !normal || err != nil {
			clearProviderBytes(result)
		}
		if acquired {
			// adapter已经承担读取结果观测；集合归还必须在其真实返回之后，最终退役异常也不能交付残留缓冲。
			p.state.releaseProvider()
		} else if !normal {
			observeSecretProvider(2, false, nil)
		}
		delivered = normal && err == nil
	}()
	if ctx == nil || p == nil || p.state == nil || p.adapter == nil {
		normal = true
		observeSecretProvider(2, false, ErrSecretProviderInvalid)
		return nil, ErrSecretProviderInvalid
	}
	if err := ctx.Err(); err != nil {
		normal = true
		observeSecretProvider(2, false, err)
		return nil, err
	}
	if err := p.state.acquireProvider(); err != nil {
		normal = true
		observeSecretProvider(2, false, err)
		return nil, err
	}
	acquired = true
	result, err = p.adapter.Read(ctx, key, maximum)
	normal = true
	if err == nil {
		observeSecretProvider(2, true, nil)
	}
	return result, err
}

// acquireProvider 业务作用：在同一锁下复核整个集合的准入及实际责任额度，不让分布于不同adapter的请求绕过总量。
// 参数说明: 无。
// 返回：成功登记责任，关闭或满额拒绝；不调用外部代码或日志。
func (s *secretProviderSetState) acquireProvider() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 全集合关闭门禁在任何退役日志前生效，即使某个adapter的Close尚未开始也不能再获得调用资格。
	if s.closing {
		return ErrSecretProviderClosed
	}
	if s.active >= s.capacity {
		return ErrSecretProviderCapacity
	}
	s.active++
	return nil
}

// releaseProvider 业务作用：归还真实读取责任，由最后一个使用者承担已经请求的整批退役。
// 参数说明: 无。
// 返回：减计在途，必要时同步关闭所有adapter；不创建后台清理任务，不要求已超时等待者再次调用Close。
func (s *secretProviderSetState) releaseProvider() {
	s.mu.Lock()
	s.active--
	finish := s.claimProviderClose()
	s.mu.Unlock()
	if finish {
		s.finishProviderClose()
	}
}

// claimProviderClose 业务作用：在持有状态锁且全部已准入调用真实返回后取得唯一整批退役责任。
// 参数说明: 无。
// 返回：唯一执行者为true；其它调用只观察同一个完成信号，不能重复关闭。
func (s *secretProviderSetState) claimProviderClose() bool {
	if !s.closing || !s.announced || s.active != 0 || s.finalizing {
		return false
	}
	s.finalizing = true
	return true
}

// closeOwnedProvider 业务作用：完成一份自有adapter退役，异常观测仍被集合记录为未正常完成。
// 参数说明：
// - provider：没有在途读取的自有adapter，不能由外部宿主取得直接访问能力。
// 返回：正常或异常均保留物理关闭责任；失败只记录固定类别，不保存外部错误正文。
func (s *secretProviderSetState) closeOwnedProvider(provider *nasecret.VaultKV2Provider) {
	normal := false
	defer func() {
		if !normal {
			s.mu.Lock()
			s.closeErr = ErrSecretProviderClose
			s.mu.Unlock()
		}
	}()
	if err := provider.Close(context.Background()); err != nil {
		return
	}
	normal = true
}

// finishProviderClose 业务作用：保证所有自有adapter都有真实关闭机会，某一项日志panic或Goexit不能跳过其余项。
// 参数说明: 无。
// 返回：物理状态先发布，集合最终日志结束后才发出done；异常继续原样传播且之后等待返回固定关闭失败。
func (s *secretProviderSetState) finishProviderClose() {
	defer func() {
		closed := true
		for _, provider := range s.owned {
			closed = closed && provider.Snapshot().Closed
		}
		s.mu.Lock()
		s.closed = closed
		if !closed {
			s.closeErr = ErrSecretProviderClose
		}
		failed := s.closeErr != nil
		s.mu.Unlock()
		logged := false
		defer func() {
			if !logged {
				s.mu.Lock()
				s.closeErr = ErrSecretProviderClose
				s.mu.Unlock()
			}
			close(s.done)
		}()
		if failed {
			applicationLogger.Error("provider set retirement failed", "operation", "secret_provider_set_closed", "state_sequence", 2)
		} else {
			applicationLogger.Info("provider set closed", "operation", "secret_provider_set_closed", "state_sequence", 2)
		}
		logged = true
	}()
	// 每项都以独立defer登记，防止前一项异常退出时遗失尚未清除的token；最多16项，栈责任固定有界。
	for _, provider := range s.owned {
		defer s.closeOwnedProvider(provider)
	}
}

// Close 业务作用：一次性停止整个提供器集合的新读取，并可重复等待实际调用、token清除及最终日志完成。
// 参数说明：
// - ctx：本次等待预算，超时不会取消既有读取，也不会遗失最后使用者的清理责任。
// 返回：全部责任结束才成功，取消保持context身份；异常退役保留固定关闭错误，任何结果都不重新开放集合。
func (s *SecretProviderSet) Close(ctx context.Context) error {
	if s == nil || s.state == nil {
		observeSecretProvider(3, false, ErrSecretProviderInvalid)
		return ErrSecretProviderInvalid
	}
	return s.state.closeProviders(ctx)
}

// closeProviders 业务作用：把集合门禁、唯一退役与真实完成等待绑定到固定状态，避免宿主句柄赋值改变关闭对象。
// 参数说明：
// - ctx：等待取消与期限；nil不改变状态。
// 返回：完成信号优先于同时发生的取消，等待失败保持关闭状态；同步清理和日志不由等待预算抢占。
func (s *secretProviderSetState) closeProviders(ctx context.Context) (err error) {
	normal := false
	defer func() {
		observeSecretProvider(3, normal && err == nil, err)
	}()
	if ctx == nil || s.done == nil {
		normal = true
		return ErrSecretProviderInvalid
	}
	s.mu.Lock()
	started := !s.closing
	// 先撤销所有旧绑定的准入，再输出关闭事件；不可因串行关闭某一adapter受阻而放行其它adapter。
	s.closing = true
	s.mu.Unlock()
	func() {
		if !started {
			return
		}
		observed := false
		defer func() {
			s.mu.Lock()
			if !observed {
				s.closeErr = ErrSecretProviderClose
			}
			// 首次关闭事件也属于唯一退役责任；它真正退出后才允许最后使用者或本调用发布最终完成。
			s.announced = true
			finish := s.claimProviderClose()
			s.mu.Unlock()
			if finish {
				s.finishProviderClose()
			}
		}()
		applicationLogger.Info("provider set closing", "operation", "secret_provider_set_closing", "state_sequence", 1)
		observed = true
	}()
	select {
	case <-s.done:
		normal = true
		return s.providerCloseError()
	default:
	}
	select {
	case <-s.done:
		normal = true
		return s.providerCloseError()
	case <-ctx.Done():
		select {
		case <-s.done:
			normal = true
			return s.providerCloseError()
		default:
		}
		normal = true
		return ctx.Err()
	}
}

// providerCloseError 业务作用：在完成后读取集合持久的退役裁决，供并发等待者取得一致事实。
// 参数说明: 无。
// 返回：正常退役为nil，物理或终态异常返回固定关闭错误。
func (s *secretProviderSetState) providerCloseError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}

// Snapshot 业务作用：不等待网络或日志地观察集合准入、总额度及物理退役状态。
// 参数说明: 无。
// 返回：独立非敏感状态，nil或零值视为关闭；Closed不替代Close对最后日志的等待。
func (s *SecretProviderSet) Snapshot() SecretProviderSetState {
	if s == nil || s.state == nil {
		return SecretProviderSetState{Closed: true}
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return SecretProviderSetState{
		Providers: len(state.owned),
		Active:    state.active,
		Capacity:  state.capacity,
		Closing:   state.closing,
		Closed:    state.closed,
	}
}

// String 业务作用：阻止默认格式化展开集合内的网络目标和token。
// 参数说明: 无。
// 返回：固定类型名称。
func (s SecretProviderSet) String() string {
	return "napp.SecretProviderSet"
}

// GoString 业务作用：保持详细格式化中的凭据保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (s SecretProviderSet) GoString() string {
	return s.String()
}

// LogValue 业务作用：阻止结构化日志递归展开注册表及adapter。
// 参数说明: 无。
// 返回：固定类型文本。
func (s SecretProviderSet) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
