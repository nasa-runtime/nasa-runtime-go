package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

var (
	ErrTombstoneRetirementInput    = errors.New("nadis/job: tombstone retirement input rejected")
	ErrTombstoneRetirementRejected = errors.New("nadis/job: tombstone retirement refused")
	ErrTombstoneRetirementUnknown  = errors.New("nadis/job: tombstone retirement outcome unknown")
)

//go:embed lua/retire_tombstone.lua
var retireTombstoneScript string

type TombstoneRetirementResult struct {
	Retired         bool
	RedisNow        int64
	RemainingMillis int64
	Reaping         bool
	RemovedJob      bool
	RemovedSchedule bool
}

// RetireTombstone 业务作用：让保留期已到且索引收敛已完成的删除任务退出枚举与调度，同时持续保留删除和fencing历史。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，覆盖原布局确认、原子退出及最终日志。
// - expected：本Layout.ReadDefinition交付的原DELETED快照，只提供来源、修订和摘要条件，不提供管理授权。
// 返回：完整退出或正常等待事实；拒绝和Unknown均不交付部分结果，Unknown可能已移除索引但不会重发。定义HASH及fences字段始终保留，旧Run不可因本操作重新获得执行权。
func (l *Layout) RetireTombstone(ctx context.Context, expected *DefinitionRecord) (result TombstoneRetirementResult, err error) {
	return l.retireTombstone(ctx, expected, nil)
}

// retireTombstone 业务作用：按原定义快照退出墓碑索引，受管调用在停止和写入未决时保护共同节点。
// 参数说明：
// - ctx：覆盖原布局复验、命令及诊断的同一总预算。
// - expected：已经观察的本布局删除记录，提交时再次核对修订和摘要。
// - profile：受管节点冻结的运行合同，只读复验既有标记；显式调用为空。
// 返回：已确认退出、正常待办或固定拒绝。受管调用遇到合法状态变化时保留新事实，由后续轮次观察。
func (l *Layout) retireTombstone(ctx context.Context, expected *DefinitionRecord, profile *runtimeProfileState) (result TombstoneRetirementResult, err error) {
	if l == nil || l.state == nil {
		return result, ErrLayout
	}
	if expected == nil || expected.state == nil || expected.state.origin != l.state.keyspace || expected.state.description.State != DefinitionDeleted {
		return result, ErrTombstoneRetirementInput
	}
	if err = layoutCallContext(ctx); err != nil {
		return result, err
	}
	s := l.state
	d := &expected.state.description
	k := &Keyspace{state: s.keyspace}
	indexes, routeErr := k.Shard(d.Shard)
	if routeErr != nil {
		return result, ErrTombstoneRetirementInput
	}
	keys, routeErr := k.Job(d.Shard, d.Name)
	if routeErr != nil {
		return result, ErrTombstoneRetirementInput
	}
	// 原布局不成立时不能解释其删除历史，原子脚本还会复验当前任务和期望条件。
	if profile == nil {
		if err = l.Confirm(ctx); err != nil {
			if err == ErrSourceBusy {
				s.observeTombstoneRetirement(result, err, false)
			}
			return result, err
		}
	}
	select {
	case s.source.slots <- struct{}{}:
	default:
		s.observeTombstoneRetirement(result, ErrSourceBusy, false)
		return result, ErrSourceBusy
	}
	// 期限取消不等于索引命令或日志已退出，真实返回前持续保留原来源额度。
	defer func() {
		<-s.source.slots
	}()
	completed, changed, sent := false, false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = TombstoneRetirementResult{}, ErrTombstoneRetirementUnknown
			if profile != nil && !sent {
				err = errTombstoneSelectionRead
			}
		}
		if profile != nil && err == ErrTombstoneRetirementUnknown {
			// 索引可能已被部分退出，必须在最终日志前关闭全节点后续动作并保留未知责任。
			protectOrdinaryUnknown(ctx, err)
		}
		observed := err
		if changed && observed == nil {
			observed = ErrTombstoneRetirementRejected
		}
		s.observeTombstoneRetirement(result, observed, changed)
	}()
	s.recoverTombstoneRetirementCapacity()
	if profile != nil {
		if fanoutControlContextClosed(ctx) {
			completed = true
			return result, ErrRuntimeNodeStopped
		}
		// 受管节点只采纳现有原标记，退出索引前不能以补建标记恢复已失去的合同证据。
		if err = profile.readFanoutDeliveryMarkers(ctx); err != nil {
			completed = true
			if err == ErrFanoutDeliveryVerification {
				err = errTombstoneSelectionRead
			}
			return result, err
		}
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return result, err
	}
	if profile != nil && fanoutControlContextClosed(ctx) {
		// 最终复验可以和停止相遇，关闭后保留已有墓碑供其它节点接续。
		completed = true
		return result, ErrRuntimeNodeStopped
	}
	// 先在同一原子段确认保留期、收敛标记和全部控制字段，再仅退出索引，不能擦除旧Run所依赖的删除证据。
	sent = true
	raw, commandErr := s.source.client.Eval(ctx, retireTombstoneScript, []string{
		indexes.Jobs,
		indexes.Schedule,
		keys.Definition,
		indexes.Fences,
		indexes.Reaping,
	}, d.Name, s.source.qualifier, strconv.FormatUint(uint64(d.Shard), 10), strconv.FormatInt(d.Revision, 10), d.Digest).Result()
	if commandErr != nil {
		err = ErrTombstoneRetirementUnknown
	} else {
		result, err = parseTombstoneRetirementReply(raw)
		if err == ErrTombstoneRetirementRejected {
			// 回执已整体验证为封闭门禁，正常状态推进与损坏控制证据使用不同观测等级。
			fields := raw.([]any)
			code := fields[0].(string)
			changed = code == "NOT_FOUND" || code == "DEFINITION_MISMATCH" || code == "STATE_MISMATCH"
			if profile != nil && changed {
				// 新定义或另一节点的已知推进使用其当前修订，旧候选零写退出当前轮次。
				err = nil
			}
		}
	}
	completed = true
	return result, err
}

// parseTombstoneRetirementReply 业务作用：只接受完整的索引退出或等待事实，畸形回执不能被解释为已回收存量Run。
// 参数说明：
// - raw：一次原子退出脚本的完整回复。
// 返回：规范时刻、等待或实际移除标志；已知门禁固定拒绝，其余形状、数字或因果关系异常整体Unknown。
func parseTombstoneRetirementReply(raw any) (TombstoneRetirementResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return TombstoneRetirementResult{}, ErrTombstoneRetirementUnknown
	}
	values := make([]string, len(fields))
	for i, field := range fields {
		value, ok := field.(string)
		if !ok || len(value) > 32 {
			return TombstoneRetirementResult{}, ErrTombstoneRetirementUnknown
		}
		values[i] = value
	}
	if len(values) == 1 {
		switch values[0] {
		case "NOT_FOUND", "IDENTITY_MISMATCH", "DEFINITION_MISMATCH", "STATE_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH":
			return TombstoneRetirementResult{}, ErrTombstoneRetirementRejected
		}
	}
	if len(values) != 4 {
		return TombstoneRetirementResult{}, ErrTombstoneRetirementUnknown
	}
	now, err := runRecordInteger(values[1])
	if err != nil || now <= 0 || values[3] != "0" && values[3] != "1" {
		return TombstoneRetirementResult{}, ErrTombstoneRetirementUnknown
	}
	switch values[0] {
	case "OK":
		if values[2] == "0" || values[2] == "1" {
			return TombstoneRetirementResult{
				Retired:         true,
				RedisNow:        now,
				RemovedJob:      values[2] == "1",
				RemovedSchedule: values[3] == "1",
			}, nil
		}
	case "PENDING":
		remaining, err := runRecordInteger(values[2])
		if err == nil && remaining <= MaxPersistentInteger-now && (remaining > 0 || values[3] == "1") {
			return TombstoneRetirementResult{
				RedisNow:        now,
				RemainingMillis: remaining,
				Reaping:         values[3] == "1",
			}, nil
		}
	}
	return TombstoneRetirementResult{}, ErrTombstoneRetirementUnknown
}
