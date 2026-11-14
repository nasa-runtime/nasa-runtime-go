package namappersqlite

import (
	"log/slog"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type NativeSnapshot struct {
	Method                    core.MapperMethod
	SlowThresholdMilliseconds uint64
	Statistics                sqlite.StatementStatistics
}

type NativeReader struct {
	state *nativeReadState
}

type nativeState struct {
	observers []sqlite.StatementObserver
	reader    *nativeReadState
}

type nativeReadState struct {
	methods []nativeReadMethod
}

type nativeReadMethod struct {
	method core.MapperMethod
	reader sqlite.StatementReader
}

// newNativeState 业务作用：为原静态目录的每个方法预留独立原生观察，读者与录制入口分离且不持有Source权限。
// 参数说明：
// - methods：原受信有界目录按槽位顺序交付的不可变方法身份。
// - thresholds：同一原目录完整冻结的正毫秒阈值，不允许缺失方法或按请求补默认。
// 返回：完整固定观察域，空目录合法；构造不执行SQL、日志或任何宿主回调。
func newNativeState(methods []core.MapperMethod, thresholds []uint64) (*nativeState, error) {
	if len(methods) != len(thresholds) {
		return nil, ErrInvalid
	}
	state := &nativeState{
		observers: make([]sqlite.StatementObserver, len(methods)),
		reader: &nativeReadState{
			methods: make([]nativeReadMethod, len(methods)),
		},
	}
	for index, method := range methods {
		observer, err := sqlite.NewStatementObserverWithSlowThreshold(thresholds[index])
		if err != nil {
			return nil, err
		}
		reader, err := observer.Reader()
		if err != nil {
			return nil, err
		}
		state.observers[index] = *observer
		state.reader.methods[index] = nativeReadMethod{
			method: method,
			reader: *reader,
		}
	}
	return state, nil
}

// NativeReader 业务作用：交付原client每方法原生执行窗口的独立只读历史，不暴露录制入口或Source权限。
// 参数说明: 无。
// 返回：固定原目录与原生读者；无效client拒绝，来源关闭或公开client重赋值不改绑已有读者。
func (c *Client) NativeReader() (*NativeReader, error) {
	if c == nil || c.state == nil || c.state.native == nil || c.state.native.reader == nil {
		return nil, ErrInvalid
	}
	return &NativeReader{state: c.state.native.reader}, nil
}

// NativeStatements 业务作用：按原静态方法顺序读取实际prepare到原生清理结束的统计，不把逻辑路径当成物理尝试。
// 参数说明: 无。
// 返回：各方法内部自洽的独立快照，跨方法不是同一时刻原子视图；无效client拒绝，不取得SQL资格。
func (c *Client) NativeStatements() ([]NativeSnapshot, error) {
	reader, err := c.NativeReader()
	if err != nil {
		return nil, err
	}
	return reader.Snapshot()
}

// Snapshot 业务作用：读取原目录各方法的原生执行历史，SQL完整成功与最终业务交付、事务提交分别保留。
// 参数说明: 无。
// 返回：完整目录阈值与执行统计的独立值副本；只在真实prepare登记，预检拒绝无事件，空目录合法，读取失败不交付前缀。
func (r *NativeReader) Snapshot() ([]NativeSnapshot, error) {
	if r == nil || r.state == nil {
		return nil, ErrInvalid
	}
	state := r.state
	result := make([]NativeSnapshot, len(state.methods))
	for index, method := range state.methods {
		threshold, err := method.reader.SlowThresholdMilliseconds()
		if err != nil {
			return nil, err
		}
		statistics, err := method.reader.Snapshot()
		if err != nil {
			return nil, err
		}
		result[index] = NativeSnapshot{
			Method:                    method.method,
			SlowThresholdMilliseconds: threshold,
			Statistics:                statistics,
		}
	}
	return result, nil
}

// String 业务作用：默认原生读者展示不展开目录、SQL模板或内部观察状态。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r NativeReader) String() string {
	return "namappersqlite.NativeReader"
}

// GoString 业务作用：详细格式化保持原目录业务材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r NativeReader) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不自动读取原生历史或展开目录材料。
// 参数说明: 无。
// 返回：固定摘要。
func (r NativeReader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
