package nalog

import (
	"context"
	"errors"
	"log/slog"
	"sync"
)

// ErrLogBusy 表示另一个配置交接仍拥有准备与关闭责任，本次请求未被受理。
var ErrLogBusy = errors.New("log configuration transition in progress")

// logOutput 的全部字段在同一读写锁内使用，一条事件只观察一份配置。
type logOutput struct {
	pattern *CompiledLogPattern
	level   slog.Level
	filter  *levelFilter
	color   bool
	format  Format
	guard   *Guard
}

var outputs = struct {
	sync.RWMutex
	transition sync.Mutex
	// prepared 在短交接锁内预留唯一文件候选；实际准备、回收和日志不持该锁。
	prepared *PreparedLogConfig
	current  logOutput
	// owner 即使已撤下输出也保留到真实关闭，禁止新配置与旧文件并行滚动。
	owner *Guard
}{}

var fileConfigFault EventGate

// outputSnapshot 业务作用：读取当前完整配置，供级别预筛选与状态观察。
// 参数说明: 无。
// 返回：配置值副本；其中的格式与 guard 状态由各自生命周期保持有效。
func outputSnapshot() logOutput {
	outputs.RLock()
	defer outputs.RUnlock()
	return outputs.current
}

// replaceOutput 业务作用：先完整准备候选，再排干旧文件，最后整体发布新配置。
// 参数说明：
// - file：候选文件配置，nil 表示仅控制台。
// - resolved：完整应用配置；nil 时保留当前格式与级别，仅替换文件。
// 返回：成功交付新 guard；准备失败保留旧输出，旧文件关闭失败则保持仅控制台并返回错误。
func replaceOutput(file *FileLogConfig, resolved *ResolvedLogConfig) (installed *Guard, result error) {
	defer func() {
		reportLogCondition(&fileConfigFault, "config_apply", "global", LevelWarn, result)
	}()
	// 不允许并发更新在锁外积累候选文件或后台循环；忙时直接拒绝本次更新。
	if !outputs.transition.TryLock() {
		return nil, ErrLogBusy
	}
	defer outputs.transition.Unlock()
	// 锁外准备或回收仍占唯一候选名额，不能并行打开下一代文件。
	if outputs.prepared != nil {
		return nil, ErrLogBusy
	}
	var candidate *Guard
	var err error
	if file != nil {
		candidate, err = prepareFileLogging(file)
		if err != nil {
			return nil, err
		}
	}
	outputs.RLock()
	old := outputs.owner
	outputs.RUnlock()
	if old != nil && !old.Snapshot().Drained {
		// 撤销文件准入后保留控制台，等旧文件真实 Sync/Close 才允许候选首次使用。
		// 此处不持输出锁，排干期间的诊断与业务日志仍可进入控制台。
		if err = old.CloseContext(context.Background()); err != nil {
			return nil, errors.Join(err, candidate.CloseContext(context.Background()))
		}
	}
	outputs.Lock()
	defer outputs.Unlock()
	if resolved != nil {
		outputs.current.pattern = resolved.Pattern
		outputs.current.format = resolved.Format
		outputs.current.filter = resolved.filter
		outputs.current.level = resolved.filter.root.slogLevel()
	}
	outputs.current.guard = candidate
	outputs.current.color = file != nil && file.Color
	outputs.owner = candidate
	return candidate, nil
}

// detachOutput 业务作用：只撤销指定实例的输出权限，并同时停止其全部文件准入。
// 参数说明：
// - g：需要停止的文件实例；nil 表示停止当前输出实例。
// 返回：不等待磁盘；保留 owner 供下一次配置交接等待实际退出。
func detachOutput(g *Guard) {
	outputs.Lock()
	defer outputs.Unlock()
	if g == nil {
		g = outputs.current.guard
	}
	if g == nil || g.state == nil {
		return
	}
	if active := outputs.current.guard; active != nil && active.state == g.state {
		outputs.current.guard = nil
	}
	// 与事件多目标投递共用锁，防止关闭在同一事件的 info/error 选择之间穿插。
	for _, writer := range g.state.writers {
		writer.stopAdmission()
	}
}
