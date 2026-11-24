package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

const (
	MaxMarkedReapBatch       = 256
	MaxMarkedReapScanMembers = 8192
)

var (
	ErrMarkedReapInput    = errors.New("nadis/job: marked job reap input rejected")
	ErrMarkedReapRead     = errors.New("nadis/job: marked job reap selection unavailable")
	ErrMarkedReapRejected = errors.New("nadis/job: marked job reap refused")
	ErrMarkedReapUnknown  = errors.New("nadis/job: marked job reap outcome unknown")
)

//go:embed lua/sample_reaping.lua
var sampleReapingScript string

//go:embed lua/reap_marked_job.lua
var reapMarkedJobScript string

type ReapFanoutCoordinate struct {
	RunID       string
	FanoutID    string
	RootAttempt int64
}

type MarkedReapDescription struct {
	Selected      bool
	JobName       string
	Reaped        int
	Active        bool
	FanoutPending []ReapFanoutCoordinate
}

type MarkedReapResult struct {
	description *MarkedReapDescription
}

// ReapMarkedJob 业务作用：分批收敛原分片reaping标记内的删除存量和串行交接余量，不依赖本地定义仍被注册。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，覆盖选择、分片复验、原子推进及最终日志。
// - shard：原冻结布局的分片，不跨来源或通过存储名称重新选择分片。
// 返回：完整计数、继续推进标志及待跨槽处理的Fanout坐标；保护拒绝无本次发布，Unknown可能已经部分推进且不重放。返回待处理坐标不代表Fanout桶已停止。
func (p *RuntimeProfile) ReapMarkedJob(ctx context.Context, shard uint32) (result *MarkedReapResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	batch := p.state.description.Config.ScanBatchSize
	if batch > MaxMarkedReapBatch {
		return nil, ErrMarkedReapInput
	}
	return p.reapMarkedJob(ctx, shard, batch)
}

// reapMarkedJob 业务作用：按原普通分片和受限批量收敛删除与队首余量。
// 参数说明：
// - ctx：选择、确认和写入共用的期限。
// - shard：当前原布局的调度分片。
// - batch：本轮允许的已确认收敛与跨槽坐标合计上限。
// 返回：原生回执、拒绝或部分写入的未决责任。
func (p *RuntimeProfile) reapMarkedJob(ctx context.Context, shard uint32, batch int32) (result *MarkedReapResult, err error) {
	s := p.state
	config := s.description.Config
	k := &Keyspace{state: s.layout.keyspace}
	indexes, err := k.Shard(shard)
	if err != nil {
		return nil, ErrMarkedReapInput
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if err = p.Confirm(ctx); err != nil {
		s.observeMarkedReap(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeMarkedReap(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	publishing, completed := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrMarkedReapRead
			if publishing {
				err = ErrMarkedReapUnknown
			}
		}
		if err == ErrMarkedReapUnknown {
			// 已有部分普通收敛事实时保留原待办，节点先封闭新准入再报告。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeMarkedReap(result, err)
	}()
	s.recoverMarkedReapCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	raw, readErr := s.layout.source.client.Eval(ctx, sampleReapingScript, []string{indexes.Reaping}).Result()
	if readErr != nil || ctx.Err() != nil {
		completed = true
		if ctx.Err() != nil {
			return nil, ErrLayoutContext
		}
		return nil, ErrMarkedReapRead
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 2 {
		completed = true
		return nil, ErrMarkedReapRead
	}
	code, ok := fields[0].(string)
	if ok && code == "EMPTY" && len(fields) == 1 {
		completed = true
		return &MarkedReapResult{description: &MarkedReapDescription{}}, nil
	}
	if !ok || code != "JOB" || len(fields) != 2 {
		completed = true
		return nil, ErrMarkedReapRead
	}
	name, ok := fields[1].(string)
	actualShard, routeErr := k.ScheduleShard(name)
	// 来自存储的任务名必须先通过本地共同路由算法，不能盲信它派生其它分片的写入目标。
	if !ok || routeErr != nil || actualShard != shard {
		completed = true
		return nil, ErrMarkedReapRejected
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		completed = true
		return nil, ErrFanoutMonitorClosed
	}
	// 推进脚本在同一原子段冻结有限扫描页并完成全部动态门禁后才发布；发送后的未知保留部分推进责任。
	publishing = true
	raw, commandErr := s.layout.source.client.Eval(
		ctx,
		reapMarkedJobScript,
		[]string{
			indexes.Reaping,
			indexes.Visible,
			indexes.Leases,
			indexes.Completion,
		},
		strconv.FormatInt(int64(batch), 10),
		strconv.FormatInt(config.RunRetentionMillis, 10),
		indexes.Prefix,
		name,
		s.layout.source.qualifier,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
	).Result()
	if commandErr != nil {
		err = ErrMarkedReapUnknown
	} else {
		result, err = parseMarkedReapReply(raw, name, int(batch))
	}
	completed = true
	return result, err
}

// parseMarkedReapReply 业务作用：核对完整原生计数、继续推进标志与跨槽坐标，畸形回执不能成为已收敛结论。
// 参数说明：
// - raw：一次原子推进脚本的完整回复。
// - name：已按原分片核对的私有选择结果。
// - batch：本profile冻结的终态及跨槽请求共用预算。
// 返回：完整不可变事实；保护拒绝返回固定错误，其余形状、计数或定位不成立整体Unknown，不重发。
func parseMarkedReapReply(raw any, name string, batch int) (*MarkedReapResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrMarkedReapUnknown
	}
	if len(fields) == 1 {
		code, ok := fields[0].(string)
		if ok && (code == "IDENTITY_MISMATCH" || code == "STORAGE_MISMATCH" || code == "CLOCK_MISMATCH" || code == "LIMIT") {
			return nil, ErrMarkedReapRejected
		}
		return nil, ErrMarkedReapUnknown
	}
	if len(fields) < 3 || (len(fields)-3)%3 != 0 || (len(fields)-3)/3 > batch {
		return nil, ErrMarkedReapUnknown
	}
	values := make([]string, len(fields))
	for index, field := range fields {
		value, ok := field.(string)
		bound := 16
		if index == 0 {
			bound = 128
		} else if index >= 3 && (index-3)%3 != 2 {
			bound = 32
		}
		if !ok || len(value) > bound {
			return nil, ErrMarkedReapUnknown
		}
		values[index] = value
	}
	count, err := runRecordInteger(values[1])
	if err != nil || count > int64(batch) || (len(values)-3)/3 > batch-int(count) || values[2] != "0" && values[2] != "1" {
		return nil, ErrMarkedReapUnknown
	}
	if values[0] == "" {
		if len(values) != 3 || count != 0 || values[2] != "0" {
			return nil, ErrMarkedReapUnknown
		}
		return &MarkedReapResult{description: &MarkedReapDescription{}}, nil
	}
	if values[0] != name || (count > 0 || len(values) > 3) && values[2] != "1" {
		return nil, ErrMarkedReapUnknown
	}
	view := &MarkedReapDescription{
		Selected: true,
		JobName:  name,
		Reaped:   int(count),
		Active:   values[2] == "1",
	}
	seen := make(map[string]struct{}, (len(values)-3)/3)
	for index := 3; index < len(values); index += 3 {
		id, fanout := values[index], values[index+1]
		attempt, err := runRecordInteger(values[index+2])
		if !canonicalRunID(id) || !canonicalRunID(fanout) || err != nil || attempt <= 0 {
			return nil, ErrMarkedReapUnknown
		}
		if _, duplicate := seen[id]; duplicate {
			return nil, ErrMarkedReapUnknown
		}
		seen[id] = struct{}{}
		view.FanoutPending = append(view.FanoutPending, ReapFanoutCoordinate{
			RunID:       id,
			FanoutID:    fanout,
			RootAttempt: attempt,
		})
	}
	return &MarkedReapResult{description: view}, nil
}

// Description 业务作用：显式交付收敛计数及独立跨槽待办切片，不将继续推进标志当成任务已停止的证明。
// 参数说明: 无。
// 返回：完整值及切片副本；空句柄拒绝，不重新扫描或执行跨槽取消。
func (r *MarkedReapResult) Description() (MarkedReapDescription, error) {
	if r == nil || r.description == nil {
		return MarkedReapDescription{}, ErrMarkedReapUnknown
	}
	view := *r.description
	view.FanoutPending = append([]ReapFanoutCoordinate(nil), view.FanoutPending...)
	return view, nil
}

// String 业务作用：默认格式化不展开任务、Run或Fanout待办坐标。
// 参数说明: 无。
// 返回：固定收敛结果类别。
func (r MarkedReapResult) String() string {
	return "job.MarkedReapResult"
}

// GoString 业务作用：详细格式化保持收敛事实不透明。
// 参数说明: 无。
// 返回：固定类别摘要，不触发扫描或发布。
func (r MarkedReapResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录收敛目标或跨槽材料。
// 参数说明: 无。
// 返回：固定字符串属性，不改变任务或执行权。
func (r MarkedReapResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
