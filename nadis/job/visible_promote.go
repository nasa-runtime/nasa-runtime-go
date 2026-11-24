package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

const MaxVisiblePromotionCandidates = 256

var (
	ErrVisiblePromotionInput    = errors.New("nadis/job: visible promotion input rejected")
	ErrVisiblePromotionRead     = errors.New("nadis/job: visible promotion plan unavailable")
	ErrVisiblePromotionRejected = errors.New("nadis/job: visible promotion refused")
	ErrVisiblePromotionUnknown  = errors.New("nadis/job: visible promotion outcome unknown")
)

//go:embed lua/plan_visible.lua
var planVisibleScript string

//go:embed lua/promote_visible.lua
var promoteVisibleScript string

type VisiblePromotionResultDescription struct {
	Promoted      int
	Skipped       int
	NextVisibleAt int64
	HasNext       bool
	RedisNow      int64
}

type VisiblePromotionResult struct {
	description *VisiblePromotionResultDescription
}

type visiblePromotionCandidate struct {
	id      string
	score   string
	missing bool
	fields  [14]string
}

// PromoteVisible 业务作用：为一个原分片到期的普通Run重建Dispatch入口，先验证真实任务分片和Worker摘要再原子复验发布。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，覆盖只读计划、派生校验、持久CAS及最终日志。
// - shard：原私有Keyspace内的分片，不跨来源或临时重分片。
// 返回：完整提升数量、跳过数量、下一可见时刻及同次提交Redis时间；计划失败不发布，提交失败可能已部分写入且返回Unknown，不重发、不执行Handler或启动扫描循环。
func (p *RuntimeProfile) PromoteVisible(ctx context.Context, shard uint32) (result *VisiblePromotionResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	return p.promoteObservedVisible(ctx, shard, p.state.description.Config.ScanBatchSize, nil)
}

// promoteObservedVisible 业务作用：同步执行原可见提升，在最终日志之前通知受管owner已知或未知结局，使发布保护不依赖输出进度。
// 参数说明：
// - ctx：原单次总预算，来源责任覆盖计划、提交、解释与日志。
// - shard：原私有调度分片，不替换Worker路由或提交材料。
// - limit：本次只读计划与同槽提交共同使用的原子批量上限。
// - observe：可选内部同步观察，交付短控制状态及只读计划传输是否不可用，不执行 I/O 或输出日志。
// 返回：完整回执或固定失败；未知提交保留责任，观察不释放来源额度或授予执行权。
func (p *RuntimeProfile) promoteObservedVisible(ctx context.Context, shard uint32, limit int32, observe func(*VisiblePromotionResult, error, bool)) (result *VisiblePromotionResult, err error) {
	s := p.state
	config := s.description.Config
	if limit <= 0 || limit > MaxVisiblePromotionCandidates {
		return nil, ErrVisiblePromotionInput
	}
	k := &Keyspace{state: s.layout.keyspace}
	indexes, err := k.Shard(shard)
	if err != nil {
		return nil, ErrVisiblePromotionInput
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if err = p.Confirm(ctx); err != nil {
		s.observeVisiblePromotion(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeVisiblePromotion(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	publishing, completed, readUnavailable := false, false, false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrVisiblePromotionRead
			if publishing {
				err = ErrVisiblePromotionUnknown
			}
			result = nil
		}
		if observe != nil {
			observe(result, err, readUnavailable)
		}
		s.observeVisiblePromotion(result, err)
	}()
	s.recoverVisibleCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 计划只读取固定数量控制字段；Worker摘要与任务分片由本地共享算法复验，不能盲信存储字段派生写入目标。
	raw, readErr := s.layout.source.client.Eval(
		ctx,
		planVisibleScript,
		[]string{indexes.Visible},
		strconv.FormatInt(int64(limit), 10),
		indexes.Prefix,
	).Result()
	if readErr != nil {
		readUnavailable = true
		completed = true
		return nil, ErrVisiblePromotionRead
	}
	candidates, err := s.parseVisiblePlan(raw, shard, limit)
	if err != nil {
		completed = true
		return nil, err
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	args := []any{
		strconv.FormatInt(int64(limit), 10),
		strconv.FormatInt(config.VisibilityTimeoutMillis, 10),
		strconv.FormatInt(int64(config.MaxDispatchAttempts), 10),
		strconv.FormatInt(config.MaxScanIntervalMillis, 10),
		indexes.Prefix,
		strconv.FormatInt(config.RunRetentionMillis, 10),
		s.layout.source.qualifier,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		strconv.Itoa(len(candidates)),
	}
	for _, candidate := range candidates {
		kind := "hash"
		if candidate.missing {
			kind = "none"
		}
		args = append(args, candidate.id, candidate.score, kind)
		for _, value := range candidate.fields {
			args = append(args, value)
		}
	}
	// 只有提交脚本可以改变可见索引和消息；发送许可后所有未知回复都保留可能部分发布的事实。
	publishing = true
	raw, commandErr := s.layout.source.client.Eval(
		ctx,
		promoteVisibleScript,
		[]string{indexes.Visible, indexes.Control},
		args...,
	).Result()
	if commandErr != nil {
		err = ErrVisiblePromotionUnknown
	} else {
		result, err = parseVisiblePromotionReply(raw, len(candidates))
	}
	completed = true
	return result, err
}

// parseVisiblePlan 业务作用：核对只读候选身份、来源、普通状态及派生目标，避免损坏WorkerKey把消息写入其它业务通道。
// 参数说明：
// - raw：一次有界只读脚本的完整回复。
// - shard：调用方原私有分片。
// - limit：同一次计划请求的候选上限，越界响应不能进入发布。
// 返回：不可由业务拼装的局部候选；任一记录、类型、来源、摘要或分片不成立整体拒绝，不发布部分候选。
func (s *runtimeProfileState) parseVisiblePlan(raw any, shard uint32, limit int32) ([]visiblePromotionCandidate, error) {
	outer, ok := raw.([]any)
	if !ok || len(outer) != 3 || outer[0] != "OK" {
		return nil, ErrVisiblePromotionRead
	}
	nowText, ok := outer[1].(string)
	if !ok {
		return nil, ErrVisiblePromotionRead
	}
	now, err := runRecordInteger(nowText)
	if err != nil || now <= 0 {
		return nil, ErrVisiblePromotionRead
	}
	rows, ok := outer[2].([]any)
	if !ok || len(rows) > int(limit) {
		return nil, ErrVisiblePromotionRead
	}
	k := &Keyspace{state: s.layout.keyspace}
	seen := make(map[string]struct{}, len(rows))
	result := make([]visiblePromotionCandidate, 0, len(rows))
	for _, rawRow := range rows {
		row, ok := rawRow.([]any)
		if !ok || len(row) != 3 && len(row) != 17 {
			return nil, ErrVisiblePromotionRead
		}
		values := make([]string, len(row))
		for index, value := range row {
			v, ok := value.(string)
			if !ok || len(v) > 128 {
				return nil, ErrVisiblePromotionRead
			}
			values[index] = v
		}
		id := values[0]
		if !canonicalRunID(id) {
			return nil, ErrVisiblePromotionRead
		}
		if _, exists := seen[id]; exists {
			return nil, ErrVisiblePromotionRead
		}
		seen[id] = struct{}{}
		score, err := runRecordInteger(values[1])
		if err != nil || score > now {
			return nil, ErrVisiblePromotionRead
		}
		candidate := visiblePromotionCandidate{
			id:    id,
			score: values[1],
		}
		if values[2] == "none" && len(values) == 3 {
			candidate.missing = true
			result = append(result, candidate)
			continue
		}
		if values[2] != "hash" || len(values) != 17 {
			return nil, ErrVisiblePromotionRead
		}
		copy(candidate.fields[:], values[3:])
		f := candidate.fields
		actualShard, shardErr := k.ScheduleShard(f[1])
		workerKey, keyErr := WorkerKey(f[2])
		state, stateErr := ParseState(f[5])
		if f[0] != id || shardErr != nil || actualShard != shard || keyErr != nil || f[3] != workerKey || f[4] != s.layout.source.qualifier || stateErr != nil {
			return nil, ErrVisiblePromotionRead
		}
		switch state {
		case StateCreated, StateQueued, StateBlocked, StateRunning, StateRetryWait, StateSucceeded, StateFailed, StateDead, StateSkipped, StateCancelled:
		default:
			return nil, ErrVisiblePromotionRead
		}
		protocol, err := runRecordInteger(f[6])
		if err != nil || protocol <= 0 || protocol > int64(s.layout.description.ProtocolVersion) {
			return nil, ErrVisiblePromotionRead
		}
		revision, err := runRecordInteger(f[7])
		if err != nil || revision <= 0 {
			return nil, ErrVisiblePromotionRead
		}
		if _, err = runRecordInteger(f[8]); err != nil {
			return nil, ErrVisiblePromotionRead
		}
		if f[9] != "" {
			if _, err = runRecordInteger(f[9]); err != nil {
				return nil, ErrVisiblePromotionRead
			}
		}
		if f[10] != "" || f[11] != "" || f[12] != "" && f[12] != "0" || f[13] != "" && f[13] != "0" {
			return nil, ErrVisiblePromotionRead
		}
		result = append(result, candidate)
	}
	return result, nil
}

// parseVisiblePromotionReply 业务作用：核对完整发布计数和时刻，部分或不一致回执不能变成已完成提升。
// 参数说明：
// - raw：一次持久提交脚本回复。
// - count：本次原私有候选数量。
// 返回：精确完整OK；保护拒绝返回固定错误，未知形状或越界数值整体Unknown，不重放。
func parseVisiblePromotionReply(raw any, count int) (*VisiblePromotionResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 5 {
		return nil, ErrVisiblePromotionUnknown
	}
	if len(fields) == 1 {
		code, ok := fields[0].(string)
		if ok && (code == "IDENTITY_MISMATCH" || code == "STORAGE_MISMATCH" || code == "CLOCK_MISMATCH" || code == "LIMIT") {
			return nil, ErrVisiblePromotionRejected
		}
		return nil, ErrVisiblePromotionUnknown
	}
	if len(fields) != 5 || fields[0] != "OK" {
		return nil, ErrVisiblePromotionUnknown
	}
	values := make([]string, 4)
	for index := 1; index < 5; index++ {
		text, ok := fields[index].(string)
		if !ok || len(text) > 16 {
			return nil, ErrVisiblePromotionUnknown
		}
		values[index-1] = text
	}
	promoted, err := runRecordInteger(values[0])
	if err != nil || promoted > int64(count) {
		return nil, ErrVisiblePromotionUnknown
	}
	skipped, err := runRecordInteger(values[1])
	if err != nil || skipped != int64(count)-promoted {
		return nil, ErrVisiblePromotionUnknown
	}
	now, err := runRecordInteger(values[3])
	if err != nil || now <= 0 {
		return nil, ErrVisiblePromotionUnknown
	}
	view := &VisiblePromotionResultDescription{
		Promoted: int(promoted),
		Skipped:  int(skipped),
		RedisNow: now,
	}
	if values[2] != "" {
		view.NextVisibleAt, err = runRecordInteger(values[2])
		if err != nil {
			return nil, ErrVisiblePromotionUnknown
		}
		view.HasNext = true
	}
	return &VisiblePromotionResult{description: view}, nil
}

// Description 业务作用：显式交付已确认的提升数量和下一可见时刻，保持默认日志不展开持久控制材料。
// 参数说明: 无。
// 返回：独立值副本；空句柄拒绝。Promoted只确认新增派发消息，不证明业务已领取或完成。
func (r *VisiblePromotionResult) Description() (VisiblePromotionResultDescription, error) {
	if r == nil || r.description == nil {
		return VisiblePromotionResultDescription{}, ErrVisiblePromotionUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不隐式展开提升时刻或候选坐标。
// 参数说明: 无。
// 返回：固定提升结果摘要。
func (r VisiblePromotionResult) String() string {
	return "job.VisiblePromotionResult"
}

// GoString 业务作用：详细格式化仍要求显式读取提升事实。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r VisiblePromotionResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动展开提升计数或业务坐标。
// 参数说明: 无。
// 返回：固定字符串属性，不触发派发或读取。
func (r VisiblePromotionResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
