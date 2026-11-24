package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"time"
)

const maxRuntimeTombstoneCandidates = 16

var errTombstoneSelectionRead = errors.New("nadis/job: tombstone selection unavailable")

//go:embed lua/sample_tombstones.lua
var sampleTombstonesScript string

// runRuntimeTombstoneControl 业务作用：节点就绪后独立监督普通墓碑索引退出，使停顿或积压不会占住 Fanout 控制循环。
// 参数说明：
// - ctx：携带原节点准入和排干责任的工作上下文。
// 返回：正常停止或固定失败；只读故障按受管预算接续，未决写入保留原责任。
func (s *runtimeNodeState) runRuntimeTombstoneControl(ctx context.Context) error {
	period := time.Duration(s.profile.description.Config.MaxScanIntervalMillis) * time.Millisecond
	return s.runRuntimeSourceControl(ctx, period, "tombstone_retirement", s.runRuntimeTombstoneRound)
}

// runRuntimeTombstoneRound 业务作用：对原布局每个调度分片最多推进一份退出批次，使单槽积压不会占据整轮。
// 参数说明：
// - ctx：当前节点真实工作责任。
// 返回：全部坐标有已知观察为 true；来源暂忙留待续轮，失败时交付原固定错误。
func (s *runtimeNodeState) runRuntimeTombstoneRound(ctx context.Context) (bool, error) {
	complete := true
	for shard := uint32(0); shard < s.profile.layout.keyspace.config.ShardCount; shard++ {
		if s.admission.closed() || ctx.Err() != nil {
			return false, ctx.Err()
		}
		switch err := s.sweepRuntimeTombstones(ctx, shard); err {
		case nil:
		case ErrSourceBusy:
			complete = false
		default:
			return false, err
		}
	}
	return complete && !s.admission.closed(), ctx.Err()
}

// sweepRuntimeTombstones 业务作用：沿同一分片预算重新取得删除定义并比较退出，保留并发产生的新修订。
// 参数说明：
// - parent：当前节点的真实工作上下文。
// - shard：原布局的调度分片。
// 返回：已确认退出或仍有合法待办时成功，已发送的未决结果按原类别交付。
func (s *runtimeNodeState) sweepRuntimeTombstones(parent context.Context, shard uint32) error {
	ctx, cancel := context.WithTimeout(parent, MaxLayoutCallTimeout)
	defer cancel()
	names, err := s.profile.sampleRuntimeTombstones(ctx, shard)
	if err != nil {
		return err
	}
	layout := &Layout{state: s.profile.layout}
	for _, name := range names {
		if s.admission.closed() {
			return nil
		}
		record, err := layout.ReadDefinition(ctx, name)
		if err != nil {
			return err
		}
		// 选择后定义可重新启用或退出枚举，必须以同一私有快照重新核对删除语义。
		if record == nil || record.state.description.State != DefinitionDeleted || !record.state.description.JobListed {
			continue
		}
		if _, err := layout.retireTombstone(ctx, record, s.profile); err != nil {
			return err
		}
	}
	return nil
}

// sampleRuntimeTombstones 业务作用：从原槽只读选择可退出的墓碑，在形成具体命令前核对每个返回成员的路由。
// 参数说明：
// - ctx：分片共同预算，来源额度持续覆盖实际选择与答复解释。
// - shard：原冻结调度分片。
// 返回：规范且同槽的有界任务名；读失败可重试，损坏的索引或对象拒绝整份结果。
func (s *runtimeProfileState) sampleRuntimeTombstones(ctx context.Context, shard uint32) (names []string, err error) {
	k := &Keyspace{state: s.layout.keyspace}
	indexes, err := k.Shard(shard)
	if err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			names, err = nil, errTombstoneSelectionRead
		}
	}()
	names, err = s.readRuntimeTombstones(ctx, k, indexes, shard)
	completed = true
	return names, err
}

// readRuntimeTombstones 业务作用：在已取得的来源额度中只读复验原合同和墓碑候选，限制返回与原索引同槽的成员。
// 参数说明：
// - ctx：选择与后续退出共享的分片期限。
// - k：原私有 Keyspace。
// - indexes：当前分片已经派生的 Jobs 和 Reaping 坐标。
// - shard：用于复算候选路由的原分片序号。
// 返回：全部有效候选或固定拒绝；完整读取失败不产生写入责任。
func (s *runtimeProfileState) readRuntimeTombstones(ctx context.Context, k *Keyspace, indexes ShardKeys, shard uint32) ([]string, error) {
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		if err == ErrFanoutDeliveryVerification {
			return nil, errTombstoneSelectionRead
		}
		return nil, err
	}
	limit := min(s.description.Config.ScanBatchSize, maxRuntimeTombstoneCandidates)
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		return nil, ErrRuntimeNodeStopped
	}
	raw, err := s.layout.source.client.Eval(ctx, sampleTombstonesScript, []string{indexes.Jobs, indexes.Reaping},
		strconv.FormatInt(int64(limit), 10), indexes.Prefix).Result()
	if err != nil {
		return nil, errTombstoneSelectionRead
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > int(limit)+1 || fields[0] != "OK" {
		return nil, ErrTombstoneRetirementRejected
	}
	names := make([]string, 0, len(fields)-1)
	seen := make(map[string]bool, len(fields)-1)
	for _, value := range fields[1:] {
		name, ok := value.(string)
		actual, err := k.ScheduleShard(name)
		if !ok || err != nil || actual != shard || seen[name] {
			return nil, ErrTombstoneRetirementRejected
		}
		seen[name] = true
		names = append(names, name)
	}
	return names, nil
}
