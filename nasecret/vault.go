package nasecret

import (
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const (
	// MaxVaultResponseBytes 限制一次Vault响应的完整原文，先于JSON解析执行。
	MaxVaultResponseBytes = 8 << 20
	// MaxVaultTimeout 是单次读取可配置的最长总期限。
	MaxVaultTimeout = 365 * 24 * time.Hour
	// MaxVaultInFlight 是一个adapter同时承担的实际读取及终态日志的硬上限。
	MaxVaultInFlight = 256
	// MaxVaultTokenBytes 限制独立bootstrap token的私有副本。
	MaxVaultTokenBytes = 8192
)

var (
	// ErrVaultConfiguration 表示固定目标、信任参数、bootstrap token或引用不合法。
	ErrVaultConfiguration = errors.New("nasecret: invalid vault configuration or reference")
	// ErrVaultUnavailable 表示网络、HTTP状态或正文读取失败，不保留外部错误正文。
	ErrVaultUnavailable = errors.New("nasecret: vault request did not complete")
	// ErrVaultResponse 表示响应编码或KV v2材料结构不能被无歧义地接受。
	ErrVaultResponse = errors.New("nasecret: invalid vault response")
	// ErrVaultLimit 表示响应、解析、字段或真实在途额度不足。
	ErrVaultLimit = errors.New("nasecret: vault capacity exceeded")
	// ErrVaultClosed 表示停止准入之后的新读取，不代表先前读取已经排干。
	ErrVaultClosed = errors.New("nasecret: vault provider closed")
	// ErrVaultClose 表示已经取得的响应未能成功关闭，可与首要失败同时存在。
	ErrVaultClose = errors.New("nasecret: vault response close failed")
)

// VaultOptions 固定独立KV v2 adapter的目标、响应、并发与信任边界，不接受外部可变HTTP client。
type VaultOptions struct {
	// Timeout 为零时采用3秒，显式范围为正数至365天；宿主context更早到期时不延长它。
	Timeout time.Duration
	// MaxResponseBytes 为零时采用256KiB，显式上限8MiB；所有响应字段均计费，最多额外读取一字节探测超限。
	MaxResponseBytes int
	// MaxInFlight 为零时采用16，显式范围1至256；直到终态日志结束才归还读取名额。
	MaxInFlight int
	// AllowedHosts 非空时要求endpoint的host精确命中；最多256项、每项253字节，不授予重定向到其它host的权限。
	AllowedHosts []string
	// RootCAs 为nil时使用系统根；非nil时复制宿主明确提供的信任池，不开放跳过TLS身份验证的选项。
	RootCAs *x509.CertPool
}

// VaultKV2Provider 以固定目标和独立bootstrap token读取Vault/OpenBao KV v2字符串字段。
// 宿主须在全部使用者结束后调用Close；注册表只借用，不接管token副本或连接的退役责任。
type VaultKV2Provider struct {
	state *vaultProviderState
}

type vaultProviderState struct {
	mu         sync.Mutex
	base       url.URL
	mount      string
	token      []byte
	timeout    time.Duration
	maximum    int
	capacity   int
	active     int
	closing    bool
	finalizing bool
	closed     bool
	done       chan struct{}
	transport  *http.Transport
	client     *http.Client
}

// VaultState 是adapter当前的安全状态，不包含目标、路径、token或材料。
type VaultState struct {
	// Active 包含已经受理的HTTP、响应关闭、解码与读取终态日志。
	Active int
	// Capacity 是本实例冻结的真实在途上限。
	Capacity int
	// Closing 表示已经停止新读取，既有读取仍承担原有完成责任。
	Closing bool
	// Closed 表示token和连接清理已经完成；Close仍须等待本次最终日志真正结束。
	Closed bool
}

// Read 业务作用：在固定目标执行一次KV v2读取，完整关闭响应后只交付已授权字段的独占字节分片。
// 参数说明：
// - ctx：宿主总预算，与固定Timeout取更早期限，不分离实际HTTP、关闭或日志责任。
// - key：path#field，路径最多32个安全ASCII段，字段同样为1至128字节安全段，整个引用最多512字节。
// - maximum：本次来源允许的剩余编码输入字节数，范围0至32MiB，非空字段必须完整落在额度内。
// 返回：成功缓冲完整移交调用方；失败清除自有原文和未交付结果，保留context身份，外部错误和响应正文均不传播。
func (p *VaultKV2Provider) Read(ctx context.Context, key string, maximum int) (result []byte, err error) {
	normal, delivered := false, false
	acquired := false
	var state *vaultProviderState
	if p != nil {
		state = p.state
	}
	defer func() {
		if !normal || err != nil {
			erase(result)
		}
		defer func() {
			if !delivered {
				erase(result)
			}
		}()
		// 归还名额必须晚于读取终态；最后使用者的关闭日志同样可能异常，结果只能在它也结束后交付。
		func() {
			observed := false
			defer func() {
				if !observed || !normal || err != nil {
					erase(result)
				}
				if acquired {
					state.releaseVault()
				}
			}()
			observedError := err
			if !normal {
				observedError = nil
			}
			observeVault(1, normal && err == nil, observedError)
			observed = true
		}()
		delivered = normal && err == nil
	}()
	if ctx == nil || state == nil || state.done == nil || maximum < 0 || maximum > 2*MaxBytes {
		normal = true
		return nil, ErrVaultConfiguration
	}
	path, field, valid := vaultReference(key)
	if !valid {
		normal = true
		return nil, ErrVaultConfiguration
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	if err := state.acquireVault(); err != nil {
		normal = true
		return nil, err
	}
	acquired = true
	child, cancel := context.WithTimeout(ctx, state.timeout)
	defer cancel()
	result, err = state.readVault(child, path, field, maximum)
	normal = true
	return result, err
}

// acquireVault 业务作用：在同一状态锁下复核准入与真实在途额度，关闭之后不再借出token使用资格。
// 参数说明: 无。
// 返回：成功计入一个完整读取责任；关闭或额度耗尽拒绝，不执行I/O或日志。
func (p *vaultProviderState) acquireVault() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	// 退役后不能再次借用token；在途上限覆盖日志阻塞，防止慢输出释放虚假容量。
	if p.closing {
		return ErrVaultClosed
	}
	if p.active >= p.capacity {
		return ErrVaultLimit
	}
	p.active++
	return nil
}

// releaseVault 业务作用：在真实读取及其终态结束后归还名额，并由最后一个使用者承担已请求的token退役。
// 参数说明: 无。
// 返回：实际在途数减少；需要完成关闭时在锁外执行连接清理和日志，不把责任交给后台。
func (p *vaultProviderState) releaseVault() {
	p.mu.Lock()
	p.active--
	finish := p.claimVaultClose()
	p.mu.Unlock()
	if finish {
		p.finishVaultClose()
	}
}

// claimVaultClose 业务作用：在持有状态锁且全部使用者排干时取得唯一关闭责任，先清除token再进行任何观测。
// 参数说明: 无。
// 返回：本调用取得最终清理权时为true；其余调用不得重复关闭完成信号。
func (p *vaultProviderState) claimVaultClose() bool {
	if !p.closing || p.active != 0 || p.finalizing {
		return false
	}
	p.finalizing = true
	erase(p.token)
	p.token = nil
	return true
}

// finishVaultClose 业务作用：完成唯一连接清理与关闭观测后释放真实完成信号，供所有等待者复用。
// 参数说明: 无。
// 返回：物理关闭状态先发布，终态日志在锁外结束后才解除等待；日志异常仍保留本次defer完成责任。
func (p *vaultProviderState) finishVaultClose() {
	defer close(p.done)
	p.transport.CloseIdleConnections()
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	secretLogger.Info("vault provider closed", "operation", "vault_closed", "state_sequence", 2)
}

// Close 业务作用：先停止新的token借用，再等待已经受理的HTTP、响应关闭和终态日志真正结束。
// 参数说明：
// - ctx：本次等待预算，取消后可再次等待；不改变已经受理读取的原期限。
// 返回：全部责任结束时成功，等待取消或期限保持context错误；不重新开放准入，不因超时丢失最后使用者的清理责任。
func (p *VaultKV2Provider) Close(ctx context.Context) error {
	if p == nil || p.state == nil {
		observeVault(2, false, ErrVaultConfiguration)
		return ErrVaultConfiguration
	}
	return p.state.closeVault(ctx)
}

// closeVault 业务作用：在固定实例身份内执行单次停止准入和可重复关闭等待，不受宿主句柄变量替换影响。
// 参数说明：
// - ctx：本次真实完成等待的取消与期限。
// 返回：完整关闭才成功，等待失败保持已开始的退役并由最后使用者继续承担清理。
func (p *vaultProviderState) closeVault(ctx context.Context) (err error) {
	normal := false
	defer func() {
		observeVault(2, normal && err == nil, err)
	}()
	if p == nil || p.done == nil || ctx == nil {
		normal = true
		return ErrVaultConfiguration
	}
	p.mu.Lock()
	started := !p.closing
	// 关闭业务准入先于任何日志，输出拥塞不能继续授予bootstrap token使用资格。
	p.closing = true
	finish := p.claimVaultClose()
	p.mu.Unlock()
	func() {
		if finish {
			defer p.finishVaultClose()
		}
		if started {
			secretLogger.Info("vault provider closing", "operation", "vault_closing", "state_sequence", 1)
		}
	}()
	select {
	case <-p.done:
		normal = true
		return nil
	default:
	}
	select {
	case <-p.done:
		normal = true
		return nil
	case <-ctx.Done():
		select {
		case <-p.done:
			normal = true
			return nil
		default:
		}
		normal = true
		return ctx.Err()
	}
}

// Snapshot 业务作用：在不等待网络或日志的条件下观察准入和真实在途状态。
// 参数说明: 无。
// 返回：独立状态，nil或未初始化实例视为关闭；Closed不替代Close的真实完成等待。
func (p *VaultKV2Provider) Snapshot() VaultState {
	if p == nil || p.state == nil || p.state.done == nil {
		return VaultState{Closed: true}
	}
	state := p.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return VaultState{
		Active:   state.active,
		Capacity: state.capacity,
		Closing:  state.closing,
		Closed:   state.closed,
	}
}

// String 业务作用：阻止默认格式化展开目标、token和HTTP内部配置。
// 参数说明: 无。
// 返回：固定类型名称。
func (p VaultKV2Provider) String() string {
	return "nasecret.VaultKV2Provider"
}

// GoString 业务作用：保持详细格式化中的凭据与目标保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (p VaultKV2Provider) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志遍历adapter内部凭据或请求对象。
// 参数说明: 无。
// 返回：固定类型名称字符串。
func (p VaultKV2Provider) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
