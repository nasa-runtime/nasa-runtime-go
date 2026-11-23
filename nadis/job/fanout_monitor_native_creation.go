package job

import (
	"context"
	_ "embed"
	"strconv"
)

//go:embed lua/expire_native_fanout_creation.lua
var expireNativeFanoutCreationScript string

// expireWatchedNativeFanoutCreation 业务作用：将到期的原生创建根关闭为失败并发布同桶完成和回收责任。
// 参数说明：
// - ctx：同一看门轮次的剩余期限。
// - bucket：来自该轮持久索引的原桶。
// - watched：看门已经复验的原根身份、创建截止和 Redis 时刻。
// 返回：完整发布已确认时为真；原控制合同变化或属于独立创建时为假；写入可能不完整时保留未决责任。
func (s *fanoutMonitorState) expireWatchedNativeFanoutCreation(ctx context.Context, bucket uint32, watched FanoutRootWatchDescription) (expired bool, err error) {
	p := s.profile.state
	k := &Keyspace{state: p.layout.keyspace}
	root, rootErr := k.FanoutRoot(watched.FanoutID)
	indexes, indexErr := k.Fanout(bucket)
	if rootErr != nil || indexErr != nil {
		return false, ErrFanoutRootWatchInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return false, err
	}
	select {
	case p.layout.source.slots <- struct{}{}:
	default:
		return false, ErrSourceBusy
	}
	defer func() {
		<-p.layout.source.slots
	}()
	retention := p.description.Config.FanoutRetentionMillis
	keys := []string{root, indexes.Roots, indexes.Completion, indexes.GC}
	args := []any{
		watched.FanoutID, watched.RootRunID, strconv.FormatInt(int64(watched.RootAttempt), 10),
		watched.RootJobName, strconv.FormatUint(uint64(watched.RootScheduleShard), 10), p.layout.source.qualifier,
		strconv.FormatInt(watched.DueAt, 10), strconv.FormatInt(watched.RedisNow, 10), strconv.FormatInt(retention, 10),
	}
	if fanoutControlContextClosed(ctx) {
		return false, ErrFanoutRootWatchClosed
	}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			expired, err = false, ErrFanoutRootWatchUnknown
		}
		if err == ErrFanoutRootWatchUnknown {
			// 部分状态可能已关掉当前桶，先阻止新动作，后续不得重放不完整的终态发布。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	// 同槽复验当前 CREATING 及精确创建截止后才关闭新执行并发布持久终态。
	raw, commandErr := p.layout.source.client.Eval(ctx, expireNativeFanoutCreationScript, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutRootWatchUnknown
	} else {
		expired, err = parseNativeFanoutCreationTimeout(raw, watched.RedisNow, retention)
	}
	completed = true
	return expired, err
}

// parseNativeFanoutCreationTimeout 业务作用：仅接受包含本次时刻、固定回收截止和完成流坐标的原生超时确认。
// 参数说明：
// - raw：创建超时脚本的单次实际回复。
// - observed：刚确认到期责任时的同槽时刻。
// - retention：原根终态保留毫秒。
// 返回：完整已发布事实、确定未触及或写入可能未确认。
func parseNativeFanoutCreationTimeout(raw any, observed, retention int64) (bool, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return false, ErrFanoutRootWatchUnknown
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "STALE", "CONTRACT":
			return false, nil
		case "STORAGE_MISMATCH", "CLOCK_MISMATCH":
			return false, ErrFanoutRootWatchRejected
		default:
			return false, ErrFanoutRootWatchUnknown
		}
	}
	if len(fields) != 4 || fields[0] != "OK" {
		return false, ErrFanoutRootWatchUnknown
	}
	now, nowErr := fanoutDueNumber(fields[1])
	expires, expireErr := fanoutDueNumber(fields[2])
	event, eventOK := fields[3].(string)
	if nowErr != nil || expireErr != nil || now < observed || expires-now != retention || !eventOK || !manualFireStreamID(event) {
		return false, ErrFanoutRootWatchUnknown
	}
	return true, nil
}
