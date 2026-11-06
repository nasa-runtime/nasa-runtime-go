package nalog

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

// MaxOutputRulesBytes 限制一次候选显式传入的级别、格式和pattern原文字节总量，不是消息或文件队列预算。
const MaxOutputRulesBytes = 32 << 10

var (
	// ErrOutputRulesLimit 表示候选原文、过滤声明或本地身份额度耗尽。
	ErrOutputRulesLimit = errors.New("log output rules capacity exhausted")
	// ErrOutputRulesStale 表示准备后输出基线已经改变，不能覆盖较新规则或输出资格。
	ErrOutputRulesStale = errors.New("log output rules baseline changed")
	// ErrOutputRulesConsumed 表示候选已取得过安装名额或正在/已经释放，不再拥有安装资格。
	ErrOutputRulesConsumed = errors.New("log output rules candidate already attempted")
)

// OutputRules 只控制事件级别、编码和文本格式，不取得文件路径、滚动、颜色或writer生命周期的修改权。
type OutputRules struct {
	// Level 空白按配置默认info；显式运行时关闭使用off，命名目标规则沿日志过滤语法。
	Level string
	// Format 选择nasa或json，空白为nasa；两种模式都校验Pattern。
	Format Format
	// Pattern nil使用DefaultLogPattern，非nil保留显式空串含义；仅影响文本渲染。
	Pattern *string
}

// OutputRulesState 只提供一次候选的资格和同步输出责任，Err仅保存固定错误分类。
type OutputRulesState struct {
	// OwnerID 是进程内不复用的候选关联身份，零值表示未初始化。
	OwnerID uint64
	// Attempted 表示已取得一次安装名额，普通拒绝也消耗该名额。
	Attempted bool
	// Installed 表示本候选曾成功发布，不保证之后没有其它发布者改变输出。
	Installed bool
	// Releasing 表示安装资格已撤销，实际结果输出仍未结束。
	Releasing bool
	// Released 表示候选引用与同步结果输出责任均已结束，不涉及文件关闭。
	Released bool
	// Err 只保存已取得候选名额的首次安装结果，不代替Release自身返回的等待或取消错误。
	Err error
}

// PreparedOutputRules 保管不可变规则和准备时的输出基线；使用后不可复制，不拥有文件关闭权。
// Install无I/O，Release在宿主发布锁外观察结果并解除候选资格；不创建goroutine或内部候选目录。
type PreparedOutputRules struct {
	mu      sync.Mutex
	base    logOutput
	pattern *CompiledLogPattern
	filter  *levelFilter
	format  Format
	state   OutputRulesState
}

var outputRulesSequence atomic.Uint64

// PrepareOutputRules 业务作用：在发布门禁之外编译完整事件规则，绑定当前输出基线而不改变运行态。
// 参数说明：
// - ctx：只约束本次准备的取消与期限，后续安装资格仍由宿主自己的发布门禁控制。
// - rules：调用期间保持稳定的纯事件规则，合计原文最多32KiB，过滤器和pattern另有各自额度。
// 返回：可以尝试一次Install的候选；非法输入、容量或取消时不交付候选，不创建或停止任何文件writer。
func PrepareOutputRules(ctx context.Context, rules OutputRules) (prepared *PreparedOutputRules, err error) {
	normal := false
	defer func() {
		observeOutputRulesPreparation(prepared, err, normal)
	}()
	if ctx == nil {
		normal = true
		return nil, ErrLogContext
	}
	if err = ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	pattern := DefaultLogPattern
	explicitPatternBytes := 0
	if rules.Pattern != nil {
		pattern = *rules.Pattern
		explicitPatternBytes = len(pattern)
	}
	// 每部分在减法之前单独裁决，不能让合计整数溢出绕过配置原文预算。
	if len(rules.Level) > MaxOutputRulesBytes || len(rules.Format) > MaxOutputRulesBytes-len(rules.Level) || explicitPatternBytes > MaxOutputRulesBytes-len(rules.Level)-len(rules.Format) {
		normal = true
		return nil, ErrOutputRulesLimit
	}
	if !utf8.ValidString(rules.Level) || !utf8.ValidString(string(rules.Format)) {
		normal = true
		return nil, ErrLogConfig
	}
	level := strings.TrimSpace(rules.Level)
	if level == "" {
		level = "info"
	}
	if len(level) > 16<<10 || strings.Count(level, ",") >= 128 {
		normal = true
		return nil, ErrOutputRulesLimit
	}
	filter, err := compileFilter(level)
	if err != nil {
		normal = true
		return nil, err
	}
	format, err := resolveFormat(rules.Format)
	if err != nil {
		normal = true
		return nil, err
	}
	compiled, err := Parse(pattern)
	if err != nil {
		normal = true
		return nil, err
	}
	base := outputSnapshot()
	if err = ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	id, err := nextOutputRulesIdentity()
	if err != nil {
		normal = true
		return nil, err
	}
	prepared = &PreparedOutputRules{
		base:    base,
		pattern: compiled,
		filter:  filter,
		format:  format,
		state:   OutputRulesState{OwnerID: id},
	}
	normal = true
	return prepared, nil
}

// nextOutputRulesIdentity 业务作用：为候选分配不复用的进程内关联身份，耗尽后拒绝新增候选。
// 参数说明: 无。
// 返回：正单调身份；达到uint64上限返回容量错误，不回绕为未初始化身份或复用旧编号。
func nextOutputRulesIdentity() (uint64, error) {
	for {
		previous := outputRulesSequence.Load()
		if previous == ^uint64(0) {
			return 0, ErrOutputRulesLimit
		}
		if outputRulesSequence.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}

// Install 业务作用：在宿主同步发布门禁内尝试一次完整规则交换，保留当前文件输出与真实关闭责任。
// 参数说明: 无。
// 返回：只有基线仍一致且全部短锁可立即取得时成功；争用或过期不改输出，取得候选锁后的安装结果消耗本候选的安装机会，不执行日志或外部I/O。
func (p *PreparedOutputRules) Install() error {
	if p == nil || p.state.OwnerID == 0 {
		return ErrLogConfig
	}
	if !p.mu.TryLock() {
		return ErrLogBusy
	}
	defer p.mu.Unlock()
	if p.state.Attempted || p.state.Releasing || p.state.Released {
		return ErrOutputRulesConsumed
	}
	p.state.Attempted = true
	// 文件交接可能正在锁外准备或排干；不能让规则安装穿入旧新文件交接的中间状态。
	if !outputs.transition.TryLock() {
		p.state.Err = ErrLogBusy
		return p.state.Err
	}
	defer outputs.transition.Unlock()
	// 文件候选在锁外执行真实I/O时仍持有名额，纯规则不能穿入其尚未完成的交接。
	if outputs.prepared != nil {
		p.state.Err = ErrLogBusy
		return p.state.Err
	}
	// 输出读锁内仍可能进行事件编码，宿主发布门禁不能等待它或间接等待磁盘/控制台。
	if !outputs.TryLock() {
		p.state.Err = ErrLogBusy
		return p.state.Err
	}
	defer outputs.Unlock()
	// 比较完整基线，避免候选覆盖准备后其它入口已经安装的规则或输出资格。
	if outputs.current != p.base {
		p.state.Err = ErrOutputRulesStale
		return p.state.Err
	}
	outputs.current.pattern = p.pattern
	outputs.current.filter = p.filter
	outputs.current.level = p.filter.root.slogLevel()
	outputs.current.format = p.format
	p.state.Installed = true
	return nil
}

// Release 业务作用：在宿主发布锁之外记录安装结论或放弃候选，并解除它对旧输出和编译材料的引用。
// 参数说明：
// - ctx：本次清理开始前的取消和期限，不能截断已经开始的同步结果输出。
// 返回：真正结束时nil；已释放重复调用成功，取消或并发清理拒绝可重试，不关闭原文件writer或撤销已安装规则。
func (p *PreparedOutputRules) Release(ctx context.Context) error {
	if p == nil || p.state.OwnerID == 0 {
		observeOutputRulesPhase(2, 0, ErrLogConfig, false)
		return ErrLogConfig
	}
	if ctx == nil {
		observeOutputRulesPhase(2, p.state.OwnerID, ErrLogContext, false)
		return ErrLogContext
	}
	p.mu.Lock()
	if p.state.Released {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		observeOutputRulesPhase(2, p.state.OwnerID, err, false)
		return err
	}
	p.mu.Lock()
	if p.state.Released {
		p.mu.Unlock()
		return nil
	}
	if p.state.Releasing {
		p.mu.Unlock()
		observeOutputRulesPhase(2, p.state.OwnerID, ErrLogBusy, false)
		return ErrLogBusy
	}
	// 先关闭安装资格，再锁外输出；慢日志不能让放弃中的候选重新获得发布权。
	p.state.Releasing = true
	state := p.state
	p.base = logOutput{}
	p.pattern = nil
	p.filter = nil
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.state.Releasing = false
		p.state.Released = true
		p.mu.Unlock()
	}()
	observeOutputRulesRelease(state)
	return nil
}

// Snapshot 业务作用：观察候选安装事实与仍在执行的结果输出，不暴露完整规则或文件引用。
// 参数说明: 无。
// 返回：有限独立状态；Released仅在实际Release输出结束或异常退出后成立，不代表文件输出已关闭。
func (p *PreparedOutputRules) Snapshot() OutputRulesState {
	if p == nil {
		return OutputRulesState{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}
