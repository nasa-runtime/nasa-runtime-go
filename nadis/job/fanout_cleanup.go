package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
)

var (
	ErrFanoutCleanupClosed  = errors.New("nadis/job: fanout cleanup admission closed")
	ErrFanoutCleanupUnknown = errors.New("nadis/job: fanout cleanup outcome unknown")
)

//go:embed lua/cleanup_fanout_batch.lua
var cleanupFanoutBatchTemplate string

var cleanupFanoutBatchScript = strings.Replace(cleanupFanoutBatchTemplate, "-- CLEANUP_OBSERVATION", readFanoutCleanupBatchScript, 1)

type FanoutCleanupResult struct {
	Code       string
	Deleted    int32
	NextCursor int32
	RedisNow   int64
}

// CleanupFanoutBatch 业务作用：清理同一已对账 Fanout 根的一个有界到期批次，保护共享 Stream 和当前游标。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖布局复验、实际清理、回执解释及诊断的真实退出。
// - batch：由同一运行实例读取的原清理批次，用于复验当前分片和消息归属。
// 返回：完整删除数和下一游标，末批报告 COMPLETED；确定的冲突零写拒绝。已发送但无法确认时保留未决并保护受管准入。
func (p *RuntimeProfile) CleanupFanoutBatch(ctx context.Context, batch *FanoutCleanupBatch) (result FanoutCleanupResult, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	if batch == nil || batch.profile != s || !fanoutRootTerminalResult(batch.root.State) {
		return result, ErrFanoutCleanupInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		return result, ErrFanoutCleanupClosed
	}
	keys, args, err := s.fanoutCleanupWritePacket(batch)
	if err != nil {
		return result, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCleanup(ErrSourceBusy)
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutCleanupResult{}, ErrFanoutCleanupRead
			if sent {
				err = ErrFanoutCleanupUnknown
			}
		}
		if err == ErrFanoutCleanupUnknown {
			// 清理可能已经改变远端分片，先关闭受管新准入并保留未决责任，再进入可能阻塞的诊断。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutCleanup(err)
	}()
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutCleanupRead
		}
		return result, err
	}
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		completed = true
		return result, ErrFanoutCleanupClosed
	}
	// 只有一次同槽命令能从已对账的当前游标进入删除保护，调用方超时后不能自动再发本批。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, cleanupFanoutBatchScript, keys, args...).Result()
	if commandErr != nil {
		result, err = FanoutCleanupResult{}, ErrFanoutCleanupUnknown
	} else {
		result, err = parseFanoutCleanupReply(raw, batch.description)
	}
	completed = true
	return result, err
}

// fanoutCleanupWritePacket 业务作用：由冻结批次派生原桶的删除键、逐分片消息见证和固定意图。
// 参数说明：
// - batch：已核对私有来源的原清理批次。
// 返回：可在同槽重新观察的原参数，加上只允许这些分片和消息的有限写入范围；坐标不完整时拒绝。
func (s *runtimeProfileState) fanoutCleanupWritePacket(batch *FanoutCleanupBatch) ([]string, []any, error) {
	k := &Keyspace{state: s.layout.keyspace}
	keys, args, count, err := s.fanoutCleanupBatchPacket(k, batch.root)
	if err != nil || len(batch.description.Members) != int(count) {
		return nil, nil, ErrFanoutCleanupInput
	}
	indexes, err := k.Fanout(batch.root.Bucket)
	if err != nil {
		return nil, nil, ErrFanoutCleanupInput
	}
	keys = append(keys, indexes.Receipts, indexes.Ready, indexes.Leases)
	fields := make([]string, 0, len(args)+int(count)*7+2)
	fields = append(fields, "fanout-cleanup", s.description.Fingerprint)
	for _, value := range args {
		fields = append(fields, value.(string))
	}
	args = append(args, fanoutInboxGroup, strconv.FormatInt(batch.description.RedisNow, 10))
	for _, member := range batch.description.Members {
		inbox := keys[0]
		if member.InboxMessageID != "" {
			inbox, err = k.FanoutInbox(batch.root.FanoutID, member.TargetNodeIdentity)
			if err != nil {
				return nil, nil, ErrFanoutCleanupInput
			}
		}
		shardRunID, err := ShardRunID(batch.root.FanoutID, member.Seq)
		if err != nil {
			return nil, nil, ErrFanoutCleanupInput
		}
		state, err := member.State.WireName()
		if err != nil {
			return nil, nil, ErrFanoutCleanupInput
		}
		keys = append(keys, inbox)
		row := []string{
			strconv.FormatInt(member.Seq, 10),
			strconv.FormatInt(member.AssignmentEpoch, 10),
			member.TargetNodeIdentity,
			member.InboxMessageID,
			state,
			strconv.FormatInt(member.FinishedAt, 10),
			shardRunID,
		}
		fields = append(fields, row...)
		for _, value := range row {
			args = append(args, value)
		}
	}
	intent := framedJobDigest(fields...)
	return keys, append(args, hex.EncodeToString(intent[:])), nil
}
