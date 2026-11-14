package namappersqlite

import (
	"log/slog"
	"time"

	"nasa/nalog"
	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type NativeSlowLogConfig struct {
	Enabled              bool
	IntervalMilliseconds uint64
}

type NativeSlowLogSnapshot struct {
	Method                    core.MapperMethod
	Enabled                   bool
	IntervalMilliseconds      uint64
	SlowThresholdMilliseconds uint64
	Active                    bool
	PendingSuppressed         uint64
	Sequence                  uint64
}

type NativeSlowLogReader struct {
	state *nativeSlowLogState
}

type nativeSlowLogState struct {
	config  NativeSlowLogConfig
	methods []nativeSlowLogMethod
}

type nativeSlowLogMethod struct {
	method    core.MapperMethod
	threshold uint64
	gate      *nalog.EventGate
}

// DefaultNativeSlowLogConfig 业务作用：为实际原生慢窗口设置独立固定方法限频，不把任意SQL材料带入诊断。
// 参数说明: 无。
// 返回：启用且间隔30000毫秒的固定WARN政策，快速后续窗口可记录恢复INFO，不初始化或关闭全局日志。
func DefaultNativeSlowLogConfig() NativeSlowLogConfig {
	return NativeSlowLogConfig{
		Enabled:              true,
		IntervalMilliseconds: 30000,
	}
}

// newNativeSlowLogState 业务作用：在任何宿主回调之前冻结完整原方法、原生阈值与有限诊断门禁。
// 参数说明：
// - methods：原静态目录的有序方法身份，不按请求扩张。
// - thresholds：与原Native观察共同冻结的完整正毫秒阈值。
// - config：启用标志及1至86400000毫秒正间隔，停用也须声明有效预算。
// 返回：完整纯内存日志状态；身份列表长度或预算无效时整体拒绝，不执行IO或分配执行权限。
func newNativeSlowLogState(methods []core.MapperMethod, thresholds []uint64, config NativeSlowLogConfig) (*nativeSlowLogState, error) {
	if len(methods) != len(thresholds) || config.IntervalMilliseconds < 1 || config.IntervalMilliseconds > core.MaxMapperLogCooldownMilliseconds {
		return nil, ErrInvalid
	}
	state := &nativeSlowLogState{
		config:  config,
		methods: make([]nativeSlowLogMethod, len(methods)),
	}
	for index, method := range methods {
		if thresholds[index] < 1 || thresholds[index] > core.MaxMapperSlowMilliseconds {
			return nil, ErrInvalid
		}
		state.methods[index] = nativeSlowLogMethod{
			method:    method,
			threshold: thresholds[index],
			gate:      nalog.NewEventGate(time.Duration(config.IntervalMilliseconds) * time.Millisecond),
		}
	}
	return state, nil
}

// observeNativeSlow 业务作用：只在原Source回调及其defer内处理本条真实原生窗口，许可发布先于锁外日志。
// 参数说明：
// - kind：本包固定query、stream或command。
// - slot：本调用原目录固定方法槽，不作为跨目录权限。
// - report：本条原生完整窗口证据，不得以包含映射、消费或终态日志的逻辑耗时代替。
// 返回：慢窗口有限WARN，后续真实快窗口恢复INFO并带抑制数；无尝试或停用时静默，失败须由调用方先撤权。
func (s *clientState) observeNativeSlow(kind string, slot int, report sqlite.StatementReport) {
	state := s.nativeLogs
	if state == nil || !state.config.Enabled || !report.Attempted {
		return
	}
	method := state.methods[slot]
	slow := report.NativeDuration >= time.Duration(method.threshold)*time.Millisecond
	var decision nalog.EventDecision
	if slow {
		decision = method.gate.Failure()
	} else {
		decision = method.gate.Recovery()
	}
	if !decision.Emit {
		return
	}
	attributes := []any{
		"source_id", s.identity.OwnerID,
		"method_slot", slot,
		"duration_ns", uint64(report.NativeDuration),
		"slow_threshold_ms", method.threshold,
		"suppressed", decision.Suppressed,
		"event_sequence", decision.Sequence,
	}
	if slow {
		attributes = append(attributes, "operation", kind+"_native_slow")
		mapperLogger.Warn("SQLite Mapper native window slow", attributes...)
	} else {
		attributes = append(attributes, "operation", kind+"_native_slow_recovered")
		mapperLogger.Info("SQLite Mapper native window recovered", attributes...)
	}
}

// NativeSlowLogReader 业务作用：绑定原client固定日志门禁的独立只读入口，不授予诊断输出或Source执行权限。
// 参数说明: 无。
// 返回：原目录读者；无效client拒绝，公开client重赋值及来源关闭不改变已绑定门禁历史。
func (c *Client) NativeSlowLogReader() (*NativeSlowLogReader, error) {
	if c == nil || c.state == nil || c.state.nativeLogs == nil {
		return nil, ErrInvalid
	}
	return &NativeSlowLogReader{state: c.state.nativeLogs}, nil
}

// NativeSlowLogs 业务作用：读取原方法慢日志窗口和未报告抑制事实，不把许可序号当成日志交付成功。
// 参数说明: 无。
// 返回：完整目录独立快照；每方法内部自洽、跨方法非原子，空目录合法，不调用日志或SQL。
func (c *Client) NativeSlowLogs() ([]NativeSlowLogSnapshot, error) {
	reader, err := c.NativeSlowLogReader()
	if err != nil {
		return nil, err
	}
	return reader.Snapshot()
}

// Snapshot 业务作用：读取原固定门禁的当前窗口、静态预算及抑制证据，避免为终止窗口伪造恢复。
// 参数说明: 无。
// 返回：各方法独立值副本；恢复仅由后续真实快窗口触发，读取无副作用，零值读者拒绝。
func (r *NativeSlowLogReader) Snapshot() ([]NativeSlowLogSnapshot, error) {
	if r == nil || r.state == nil {
		return nil, ErrInvalid
	}
	state := r.state
	values := make([]NativeSlowLogSnapshot, len(state.methods))
	for index, method := range state.methods {
		gate := method.gate.Snapshot()
		values[index] = NativeSlowLogSnapshot{
			Method:                    method.method,
			Enabled:                   state.config.Enabled,
			IntervalMilliseconds:      state.config.IntervalMilliseconds,
			SlowThresholdMilliseconds: method.threshold,
			Active:                    gate.Active,
			PendingSuppressed:         gate.Suppressed,
			Sequence:                  gate.Sequence,
		}
	}
	return values, nil
}

// String 业务作用：默认日志读者展示不展开原目录或日志门禁材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r NativeSlowLogReader) String() string {
	return "namappersqlite.NativeSlowLogReader"
}

// GoString 业务作用：详细格式化保持原方法与窗口状态私有。
// 参数说明: 无。
// 返回：固定摘要。
func (r NativeSlowLogReader) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不自动读取窗口或展开原目录。
// 参数说明: 无。
// 返回：固定摘要。
func (r NativeSlowLogReader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
