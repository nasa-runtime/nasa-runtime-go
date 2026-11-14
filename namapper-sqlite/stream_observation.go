package namappersqlite

import (
	"log/slog"
	"math"
	"sync"

	"nasa/nalog"
	core "nasa/namapper-core"
)

type streamState struct {
	observer  *core.MapperStreamObserver
	reader    core.MapperStreamObserver
	mu        sync.Mutex
	skipped   uint64
	saturated bool
	fault     nalog.EventGate
}

type StreamStatistics struct {
	Streams          []core.MapperStreamSnapshot
	Skipped          uint64
	SkippedSaturated bool
}

// StreamReader只持有原client的固定历史观察，不授予Source、SQL或观察登记权限。
type StreamReader struct {
	state *streamState
}

// skip 业务作用：饱和记录未能登记的流观察，不以观测容量或身份错误改变原SQL裁决。
// 参数说明: 无。
// 返回：只更新有界内存计数，不执行日志或宿主回调。
func (s *streamState) skip() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.skipped == math.MaxUint64 {
		s.saturated = true
	} else {
		s.skipped++
	}
}

// observeRegistration 业务作用：只在原来源已取得连接的责任内记录独立流观察的降级与恢复，不让诊断越过资源边界。
// 参数说明：
// - registered：本次是否已取得原固定流观察。
// - sourceID：原来源进程身份，不包含SQL或文件。
// 返回：跳过限频WARN，恢复INFO及抑制数；不按方法或请求扩张门禁。
func (s *streamState) observeRegistration(registered bool, sourceID uint64) {
	if registered {
		if event := s.fault.Recovery(); event.Emit {
			mapperLogger.Info("SQLite Mapper stream observation resumed", "operation", "stream_observation_recovered", "source_id", sourceID, "suppressed", event.Suppressed)
		}
		return
	}
	if event := s.fault.Failure(); event.Emit {
		mapperLogger.Warn("SQLite Mapper stream observation unavailable", "operation", "stream_observation_skipped", "source_id", sourceID, "suppressed", event.Suppressed)
	}
}

// StreamReader 业务作用：绑定本client原独立流历史，不公开可登记或改写观察的Core对象。
// 参数说明: 无。
// 返回：固定只读读者；无效client拒绝，不保留Source或文件权威，关闭后仍可读取历史。
func (c *Client) StreamReader() (*StreamReader, error) {
	if c == nil || c.state == nil || c.state.streams == nil {
		return nil, ErrInvalid
	}
	return &StreamReader{state: c.state.streams}, nil
}

// Streams 业务作用：读取原目录中stream方法的独立时长与部分行历史，不把普通query游标补成stream统计。
// 参数说明: 无。
// 返回：原stream方法顺序的独立快照；无效client拒绝，不表示外层事务已经提交。
func (c *Client) Streams() ([]core.MapperStreamSnapshot, error) {
	reader, err := c.StreamReader()
	if err != nil {
		return nil, err
	}
	statistics, err := reader.Snapshot()
	return statistics.Streams, err
}

// Snapshot 业务作用：从原固定观察域复制stream方法的真实在途、终态、首行与活跃/消费时长，不跟随同名新client换代。
// 参数说明: 无。
// 返回：逐方法自洽快照与跳过数，不提供整目录原子视图；零读者拒绝，普通query方法不输出零占位。
func (r *StreamReader) Snapshot() (StreamStatistics, error) {
	if r == nil || r.state == nil {
		return StreamStatistics{}, ErrInvalid
	}
	state := r.state
	all, err := state.reader.Snapshot()
	if err != nil {
		return StreamStatistics{}, err
	}
	streams := make([]core.MapperStreamSnapshot, 0, len(all))
	for _, snapshot := range all {
		description, err := snapshot.Method.Description()
		if err != nil {
			return StreamStatistics{}, ErrInvalid
		}
		if description.Operation == "stream" {
			streams = append(streams, snapshot)
		}
	}
	state.mu.Lock()
	skipped, saturated := state.skipped, state.saturated
	state.mu.Unlock()
	return StreamStatistics{
		Streams:          streams,
		Skipped:          skipped,
		SkippedSaturated: saturated,
	}, nil
}

// StreamMetrics 业务作用：绑定原client独立流历史的有界指标出口，不以原生或逻辑观察推导流事实。
// 参数说明：
// - limits：原目录全部stream方法的完整展开序列预算。
// 返回：只读结构源及显式Prometheus/中立桥入口，无效client或预算不符拒绝，不保留Source或安装路由。
func (c *Client) StreamMetrics(limits core.MapperMetricsLimits) (*core.MapperStreamMetricsSource, error) {
	if c == nil || c.state == nil || c.state.streams == nil {
		return nil, ErrInvalid
	}
	state := c.state
	return core.NewMapperStreamMetricsSource(core.MapperStreamMetricsConfig{
		Catalog: &state.catalog,
		Streams: &state.streams.reader,
		Limits:  limits,
	})
}

// String 业务作用：默认读者展示不展开流目录、模板或观察历史。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r StreamReader) String() string {
	return "namappersqlite.StreamReader"
}

// GoString 业务作用：详细读者展示保持原业务材料封闭。
// 参数说明: 无。
// 返回：固定摘要。
func (r StreamReader) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式复制或展开流历史。
// 参数说明: 无。
// 返回：固定摘要值。
func (r StreamReader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
