package job

import (
	"context"
	_ "embed"
	"errors"
	"slices"
	"strconv"
)

var (
	ErrFanoutRootWatchInput        = errors.New("nadis/job: fanout root watch input rejected")
	ErrFanoutRootWatchClosed       = errors.New("nadis/job: fanout root watch admission closed")
	ErrFanoutRootWatchVerification = errors.New("nadis/job: fanout root watch verification unavailable")
	ErrFanoutRootWatchRejected     = errors.New("nadis/job: fanout root watch refused")
	ErrFanoutRootWatchUnknown      = errors.New("nadis/job: fanout root watch outcome unknown")
)

//go:embed lua/watch_fanout_root.lua
var watchFanoutRootScript string

type FanoutRootWatchCode string

const (
	FanoutRootWatchOK              FanoutRootWatchCode = "OK"
	FanoutRootWatchNotFound        FanoutRootWatchCode = "NOT_FOUND"
	FanoutRootWatchStale           FanoutRootWatchCode = "STALE"
	FanoutRootWatchAdvanceRequired FanoutRootWatchCode = "ADVANCE_REQUIRED"
	fanoutRootWatchUnpaired        FanoutRootWatchCode = "UNPAIRED"
)

type FanoutRootWatchDescription struct {
	Code              FanoutRootWatchCode
	FanoutID          string
	DueAt             int64
	RedisNow          int64
	NextWatchAt       int64
	ReconciledAt      int64
	ExpireAt          int64
	State             FanoutRootState
	RootRunID         string
	RootAttempt       int32
	RootJobName       string
	RootScheduleShard uint32
	CancelReason      string
	ErrorType         string
}

// WatchFanoutRoot 业务作用：在同一个桶内复验到期根，并更新与当前根状态相符的下一看门时刻。
// 参数说明：
// - ctx：存活且剩余最多30秒的调用预算，覆盖只读复验、写入、解释和诊断的真实退出。
// - due：同一私有布局的根到期索引快照。
// - entry：快照中的精确根身份和到期分数，后续观察变化时需要重新扫描。
// 返回：完整根观察、孤儿坐标已移除、扫描陈旧或需要既有控制流程推进的事实。提交后无法确认时先保护同原任务准入，再返回 Unknown。普通根回填由独立流程处理。
func (p *RuntimeProfile) WatchFanoutRoot(ctx context.Context, due *FanoutWatchDueSnapshot, entry FanoutDueRootEntry) (result FanoutRootWatchDescription, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	if due == nil || due.layout != s.layout || due.description == nil || !slices.Contains(due.description.Roots.Entries, entry) {
		return result, ErrFanoutRootWatchInput
	}
	if err = layoutCallContext(ctx); err != nil {
		return result, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, err := k.FanoutRoot(entry.FanoutID)
	if err != nil {
		return result, ErrFanoutRootWatchInput
	}
	indexes, err := k.Fanout(due.description.Bucket)
	if err != nil {
		return result, ErrFanoutRootWatchInput
	}
	if fanoutControlContextClosed(ctx) {
		return result, ErrFanoutRootWatchClosed
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutRootWatch(ErrSourceBusy)
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutRootWatchDescription{}, ErrFanoutRootWatchVerification
			if sent {
				err = ErrFanoutRootWatchUnknown
			}
		}
		if err == ErrFanoutRootWatchUnknown {
			// 根字段可能已推进而索引尚未更新，后续任务不得把此结果当作整组成功或确定无写。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutRootWatch(err)
	}()
	// 采用既有布局和运行参数后才读取根身份，两次只读复验不会补建 marker。
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutRootWatchVerification
		}
		return result, err
	}
	root, err := s.layout.readFanoutRootFields(ctx, entry.FanoutID, rootKey)
	if err != nil {
		completed = true
		return result, err
	}
	interval := s.description.Config.MaxScanIntervalMillis
	observedAt := due.description.RedisNow
	args := []any{
		entry.FanoutID, strconv.FormatInt(interval, 10), strconv.FormatInt(entry.DueAt, 10),
		strconv.FormatInt(observedAt, 10), s.layout.source.qualifier, "", "", "", "", "",
	}
	if root != nil {
		v := root.description
		args[5], args[6], args[7] = v.RootRunID, strconv.FormatInt(int64(v.RootAttempt), 10), v.RootJobName
		args[8], args[9] = strconv.FormatUint(uint64(v.RootScheduleShard), 10), v.CancelReason
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return result, err
	}
	// 最后复验共同准入。已经进入真实脚本的调用保留迟到回执，取消不能抹掉已发生的状态变化。
	if fanoutControlContextClosed(ctx) {
		completed = true
		return result, ErrFanoutRootWatchClosed
	}
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, watchFanoutRootScript, []string{rootKey, indexes.Roots}, args...).Result()
	if commandErr != nil {
		err = ErrFanoutRootWatchUnknown
	} else {
		result, err = parseFanoutRootWatchReply(raw, root, entry, observedAt, interval)
	}
	completed = true
	return result, err
}
