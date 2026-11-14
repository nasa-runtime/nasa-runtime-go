package natxsqlite

import (
	"errors"
	"log/slog"
	"sync/atomic"

	"nasa/nalog"
)

const MaxLifecyclePinsPerSource = 64

var ErrLifecyclePinCapacity = errors.New("natx-sqlite: lifecycle reference capacity exceeded")
var lifecyclePinFault nalog.EventGate

// LifecyclePin仅保留原文件关闭责任，不能执行SQL、恢复来源、转交owner或释放其它凭证。
type LifecyclePin struct {
	state *lifecyclePinState
}

type lifecyclePinState struct {
	source    *dataSourceState
	reference *fileReference
	returning atomic.Bool
	done      chan struct{}
	held      atomic.Bool
}

// RetainLifecycle 业务作用：由原关闭owner为外部受管借用保留独立文件引用，使Source停止后仍等待宿主回调和终态日志真实退出。
// 参数说明: 无。
// 返回：已准备且仍接纳的原Source最多64份独立凭证；不占普通ActiveCalls、不借原生连接，失败无未交付引用，成功不保证随后来源仍开放。
func (o *DataSourceOwner) RetainLifecycle() (pin *LifecyclePin, err error) {
	var original *dataSourceState
	if o != nil {
		original = o.state
	}
	var retained *lifecyclePinState
	delivered := false
	defer func() {
		if retained != nil && !delivered {
			// 未交付的引用不能依赖宿主释放；异常诊断只归还本次凭证，不再次进入日志或丢失原panic。
			retained.release(false)
		}
	}()
	if original == nil {
		observeLifecyclePinFailure(0)
		return nil, ErrDataSourceOptions
	}
	retained, err = original.retainLifecycle()
	if err != nil {
		observeLifecyclePinFailure(original.identity.OwnerID)
		return nil, err
	}
	pin = &LifecyclePin{state: retained}
	// 引用已先登记，成功日志及其defer结束前文件不能随Source停止而被释放。
	fileLogger.Info("SQLite lifecycle reference retained", "operation", "lifecycle_pin_retained", "source_id", original.identity.OwnerID)
	if decision := lifecyclePinFault.Recovery(); decision.Emit {
		fileLogger.Info("SQLite subsequent lifecycle reference retained", "operation", "lifecycle_pin_recovered", "source_id", original.identity.OwnerID, "suppressed", decision.Suppressed)
	}
	delivered = true
	return pin, nil
}

// retainLifecycle 业务作用：以与Source停止相同的门禁登记原文件保活，不把关闭竞态解释为新一代来源权限。
// 参数说明: 无。
// 返回：原Source及文件均仍接受且独立凭证未满时取得引用；文件失证先保护来源，不执行日志或外部IO。
func (s *dataSourceState) retainLifecycle() (*lifecyclePinState, error) {
	s.mu.Lock()
	fileLost := false
	defer func() {
		s.mu.Unlock()
		if fileLost {
			s.stop()
		}
	}()
	if !s.prepared || s.stopping {
		return nil, ErrDataSourceClosed
	}
	if s.lifecyclePins >= MaxLifecyclePinsPerSource {
		return nil, ErrLifecyclePinCapacity
	}
	reference, err := s.file.state.retain()
	if err != nil {
		if err == ErrFileClosed {
			// 原文件已失去准入时不能只拒绝当前保活而让来源继续宣称健康。
			fileLost = true
			return nil, ErrDataSourceClosed
		}
		return nil, err
	}
	s.lifecyclePins++
	state := &lifecyclePinState{
		source:    s,
		reference: reference,
		done:      make(chan struct{}),
	}
	state.held.Store(true)
	return state, nil
}

// Release 业务作用：仅在宿主全部借用、defer和终态诊断退出后归还本份生命周期引用，允许原来源继续真实关闭。
// 参数说明: 无。
// 返回：所有值副本共同最多归还一次，并发调用等待同一次真实归还；nil无动作，诊断异常仍归还本份引用且保持原异常语义，不强制解除未知原生责任。
func (p *LifecyclePin) Release() {
	var state *lifecyclePinState
	if p != nil {
		state = p.state
	}
	if state != nil {
		state.release(true)
	}
}

// release 业务作用：统一已交付归还与未交付撤销，凭证及日志真实退出前保留原文件引用，不依赖GC清理。
// 参数说明：
// - observe：宿主显式归还记录开始事件；未交付异常清理不得再次调用诊断。
// 返回：同步日志及其defer退出后恰一次减少原计数与文件引用，最后由原关闭责任确认文件实际释放。
func (p *lifecyclePinState) release(observe bool) {
	if !p.returning.CompareAndSwap(false, true) {
		// 同份凭证只交接一次归还责任；其它值副本在无控制锁的等待中观察真实结束，不重复输出或释放。
		<-p.done
		return
	}
	defer close(p.done)
	defer func() {
		// 本方法所有同步观察已结束才归还原文件；Source自身仍按原生关闭证据决定能否释放其关闭根。
		p.reference.release()
		p.source.mu.Lock()
		p.source.lifecyclePins--
		p.source.mu.Unlock()
		p.held.Store(false)
	}()
	if observe {
		fileLogger.Info("SQLite lifecycle reference returning", "operation", "lifecycle_pin_releasing", "source_id", p.source.identity.OwnerID)
	}
}

// Held 业务作用：观察本份凭证是否仍承担原文件归还责任，不把逻辑释放开始误当实际引用已退出。
// 参数说明: 无。
// 返回：本份引用及归还观察尚未全部退出时true；nil或真实归还完成为false，不证明Source或文件已关闭。
func (p *LifecyclePin) Held() bool {
	return p != nil && p.state != nil && p.state.held.Load()
}

// observeLifecyclePinFailure 业务作用：用固定有界类别记录生命周期保活的容量或资格拒绝，不输出文件或配置材料。
// 参数说明：
// - sourceID：原Source固定进程身份，无原来源时为零。
// 返回：限频WARN与抑制数；不在来源或文件锁内执行IO，不以拒绝取消其它保活。
func observeLifecyclePinFailure(sourceID uint64) {
	if decision := lifecyclePinFault.Failure(); decision.Emit {
		fileLogger.Warn("SQLite lifecycle reference rejected", "operation", "lifecycle_pin_rejected", "source_id", sourceID, "suppressed", decision.Suppressed)
	}
}

// String 业务作用：凭证默认格式不展开原来源、文件或内部引用。
// 参数说明: 无。
// 返回：固定类型摘要，不代表仍持有或已经释放。
func (p LifecyclePin) String() string {
	return "natx-sqlite.LifecyclePin"
}

// GoString 业务作用：详细格式同样保持引用内部状态封闭。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p LifecyclePin) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式输出生命周期引用或来源材料。
// 参数说明: 无。
// 返回：固定摘要。
func (p LifecyclePin) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
