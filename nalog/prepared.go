package nalog

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

// MaxLogCandidateBytes 限制完整日志候选的显式文本与路径上下文总量，不包含日志正文或队列。
const MaxLogCandidateBytes = 64 << 10

var (
	// ErrLogCandidateLimit 表示候选输入或进程内身份容量耗尽。
	ErrLogCandidateLimit = errors.New("log candidate capacity exhausted")
	// ErrLogCandidateStale 表示准备期间输出基线已变，拒绝覆盖当时的运行态。
	ErrLogCandidateStale = errors.New("log candidate baseline changed")
	// ErrLogCandidateConsumed 表示已经尝试安装或开始释放，不能再次发布。
	ErrLogCandidateConsumed = errors.New("log candidate installation consumed")
	// ErrLogRetirement 表示待回收文件已经真实退出，但写入或关闭存在失败事实。
	ErrLogRetirement = errors.New("log candidate file retirement failed")
)

// LogCandidateState 区分同步安装、持续回收和历史失败，不包含路径或配置材料。
type LogCandidateState struct {
	// OwnerID 是不复用的进程内候选关联身份。
	OwnerID uint64
	// Attempted 表示已取得唯一安装尝试名额，拒绝也消耗该名额。
	Attempted bool
	// Installed 表示完整路由曾成功发布，不代表全部排队记录已经写入磁盘。
	Installed bool
	// ReleaseStarted 永久撤销剩余安装资格，等待超时也不会重开。
	ReleaseStarted bool
	// Releasing 表示一次Release的真实等待或同步结果输出仍在执行。
	Releasing bool
	// Released 表示候选回收及日志责任已经结束，当前安装文件仍由manager拥有。
	Released bool
	// InstallErr 保存首次已取得名额的安装错误，只使用固定哨兵。
	InstallErr error
	// RetirementErr 保存真实回收结束时的固定失败事实，不因重复Release成功而清除。
	RetirementErr error
}

// PreparedLogConfig 保留唯一进程文件候选及原manager责任，使用后不可复制。
// Install只发布路由；宿主必须在发布锁外Release，才能停止旧文件并归还候选名额。
type PreparedLogConfig struct {
	mu        sync.Mutex
	manager   *logManagerState
	done      chan struct{}
	base      logOutput
	resolved  *ResolvedLogConfig
	candidate *Guard
	retired   *Guard
	state     LogCandidateState
}

var logCandidateSequence atomic.Uint64

// Prepare 业务作用：在应用发布锁外预留唯一文件候选，完整解析和打开资源而保持旧输出服务。
// 参数说明：
// - ctx：本次准备取消与期限，只在实际同步步骤之间裁决，不能截断正在进行的文件或日志I/O。
// - cfg：完整日志配置，调用期间必须保持稳定；不读取RUST_LOG。
// - location：稳定的路径策略与应用上下文，不能为nil。
// 返回：未安装候选；拒绝或异常退出会实际关闭已创建文件后归还名额，旧输出保持原有资格。
func (m *LogManager) Prepare(ctx context.Context, cfg *LogConfig, location *LogContext) (prepared *PreparedLogConfig, err error) {
	var owned *PreparedLogConfig
	normal := false
	delivered := false
	defer func() {
		defer func() {
			if !delivered && owned != nil {
				defer owned.releaseReservation()
				// 准备未交付时仍由本调用关闭资源，取消或日志异常不能遗失已经打开的文件。
				err = errors.Join(err, owned.candidate.CloseContext(context.Background()))
			}
		}()
		observeLogCandidatePreparation(prepared, err, normal)
		delivered = normal && err == nil && prepared != nil
	}()
	if ctx == nil {
		normal = true
		return nil, ErrLogContext
	}
	if err = ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	if err = checkLogCandidateInput(cfg, location); err != nil {
		normal = true
		return nil, err
	}
	owned, err = m.reserveLogCandidate()
	if err != nil {
		normal = true
		return nil, err
	}
	owned.resolved, err = cfg.Resolve(location)
	if err != nil {
		normal = true
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	if owned.resolved.File != nil {
		owned.candidate, err = prepareFileLoggingAfter(owned.resolved.File, owned.retired)
		if err != nil {
			normal = true
			return nil, err
		}
	}
	if err = ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	normal = true
	return owned, nil
}

// checkLogCandidateInput 业务作用：在创建资源之前限制完整候选的文本规模和编码，避免路径上下文绕过预算。
// 参数说明：
// - cfg：完整显式配置，各指针字段在调用期间保持稳定。
// - location：路径推导材料，即使某字段本次不使用也计入输入总量。
// 返回：有效有界材料为nil，空配置、非法UTF-8或容量超界时明确拒绝。
func checkLogCandidateInput(cfg *LogConfig, location *LogContext) error {
	if cfg == nil || location == nil {
		return ErrLogConfig
	}
	parts := []string{cfg.Level, string(cfg.Format), location.AppName, location.DefaultLogRoot}
	if cfg.Path != nil {
		parts = append(parts, *cfg.Path)
	}
	if cfg.Pattern != nil {
		parts = append(parts, *cfg.Pattern)
	}
	remaining := MaxLogCandidateBytes
	for _, part := range parts {
		if len(part) > remaining {
			return ErrLogCandidateLimit
		}
		if !utf8.ValidString(part) {
			return ErrLogConfig
		}
		remaining -= len(part)
	}
	level := cfg.BootstrapLevel()
	if len(level) > 16<<10 || strings.Count(level, ",") >= 128 {
		return ErrLogCandidateLimit
	}
	return nil
}

// reserveLogCandidate 业务作用：在打开任何文件前取得manager与进程唯一候选名额，避免慢回收累积文件代际。
// 参数说明: 无。
// 返回：已绑定完整输出基线的候选；关闭、争用或身份耗尽时不取得资源权限，不持锁跨I/O。
func (m *LogManager) reserveLogCandidate() (*PreparedLogConfig, error) {
	if m == nil || m.state == nil {
		return nil, ErrLogClosed
	}
	if !m.state.mu.TryLock() {
		return nil, ErrLogBusy
	}
	defer m.state.mu.Unlock()
	if m.state.closed {
		return nil, ErrLogClosed
	}
	if m.state.pending != nil || !outputs.transition.TryLock() {
		return nil, ErrLogBusy
	}
	defer outputs.transition.Unlock()
	if outputs.prepared != nil {
		return nil, ErrLogBusy
	}
	id := logCandidateSequence.Load()
	if id == ^uint64(0) {
		return nil, ErrLogCandidateLimit
	}
	// 身份分配由唯一交接锁串行化，耗尽后保留末值，不回绕复用旧候选身份。
	logCandidateSequence.Store(id + 1)
	outputs.RLock()
	p := &PreparedLogConfig{
		manager: m.state,
		done:    make(chan struct{}),
		base:    outputs.current,
		retired: outputs.owner,
		state:   LogCandidateState{OwnerID: id + 1},
	}
	outputs.RUnlock()
	m.state.pending = p
	outputs.prepared = p
	return p, nil
}

// Install 业务作用：在应用同步发布门禁内一次性交换完整规则及新文件队列，不等待文件或执行结果日志。
// 参数说明: 无。
// 返回：只有原输出基线仍一致且短锁立即可得才成功；普通拒绝保留当时输出并消耗已取得的尝试名额。
func (p *PreparedLogConfig) Install() error {
	if p == nil || p.done == nil {
		return ErrLogConfig
	}
	if !p.mu.TryLock() {
		return ErrLogBusy
	}
	defer p.mu.Unlock()
	if p.state.Attempted || p.state.ReleaseStarted {
		return ErrLogCandidateConsumed
	}
	p.state.Attempted = true
	if !outputs.transition.TryLock() {
		p.state.InstallErr = ErrLogBusy
		return p.state.InstallErr
	}
	defer outputs.transition.Unlock()
	if !outputs.TryLock() {
		p.state.InstallErr = ErrLogBusy
		return p.state.InstallErr
	}
	defer outputs.Unlock()
	// 完整基线及名额同时复验；其它setter或旧owner撤权后不能用旧候选覆盖新事实。
	if outputs.prepared != p || outputs.current != p.base || outputs.owner != p.retired {
		p.state.InstallErr = ErrLogCandidateStale
		return p.state.InstallErr
	}
	resolved := p.resolved
	outputs.current = logOutput{
		pattern: resolved.Pattern,
		level:   resolved.filter.root.slogLevel(),
		filter:  resolved.filter,
		format:  resolved.Format,
		guard:   p.candidate,
		color:   resolved.File != nil && resolved.File.Color,
	}
	outputs.owner = p.candidate
	p.manager.guard.Store(p.candidate)
	p.state.Installed = true
	return nil
}

// releaseReservation 业务作用：在真实候选回收和同步日志结束后归还进程及manager名额，允许下一次文件更新。
// 参数说明: 无。
// 返回：关闭唯一完成通知，兼容关闭入口可以继续；调用者已承担全部未安装或旧文件关闭责任。
func (p *PreparedLogConfig) releaseReservation() {
	outputs.transition.Lock()
	if outputs.prepared == p {
		outputs.prepared = nil
	}
	outputs.transition.Unlock()
	p.manager.mu.Lock()
	if p.manager.pending == p {
		p.manager.pending = nil
		close(p.done)
	}
	p.manager.mu.Unlock()
}

// Snapshot 业务作用：观察候选发布、回收等待和保留的固定失败事实，不展开材料或文件对象。
// 参数说明: 无。
// 返回：独立有限快照；Released说明回收责任结束，成功还须分别检查安装及回收错误。
func (p *PreparedLogConfig) Snapshot() LogCandidateState {
	if p == nil {
		return LogCandidateState{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}
