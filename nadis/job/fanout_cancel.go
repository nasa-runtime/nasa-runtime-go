package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"
)

var (
	ErrFanoutCancelRequest      = errors.New("nadis/job: fanout cancellation request rejected")
	ErrFanoutCancelRejected     = errors.New("nadis/job: fanout cancellation protection refused")
	ErrFanoutCancelVerification = errors.New("nadis/job: fanout cancellation observation unavailable")
	ErrFanoutCancelUnknown      = errors.New("nadis/job: fanout cancellation protection outcome unknown")
)

//go:embed lua/protect_fanout_cancel.lua
var protectFanoutCancelScript string

// RequestFanoutCancel 业务作用：先持久关闭原桶的新执行权，再交付独立取消保护确认，不以分片读取或业务退出作为保护前提。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，覆盖读取、保护及真实日志退出。
// - fanoutID：原32字符小写hex批次身份，自动沿冻结来源定位，不搜索其它桶。
// - reason：1至4096字节且非全空白的UTF-8取消原因，保持原文，不自动进入诊断。
// 返回：完整保护、同意图零写采用或当前根终态观察；缺席根不重建。只读失败不发送保护，发送后异常整体Unknown，不补半写或重发。不取消分片、不撤销运行中owner、不确认业务退出或完成普通根。
func (p *RuntimeProfile) RequestFanoutCancel(ctx context.Context, fanoutID, reason string) (result *FanoutCancelResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if !canonicalRunID(fanoutID) || len(reason) == 0 || len(reason) > 4096 || !utf8.ValidString(reason) || strings.TrimSpace(reason) == "" {
		return nil, ErrFanoutCancelRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	fanoutID, reason = strings.Clone(fanoutID), strings.Clone(reason)
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, err := k.FanoutRoot(fanoutID)
	if err != nil {
		return nil, ErrFanoutCancelRequest
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutCancel(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCancel(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCancelVerification
			if sent {
				err = ErrFanoutCancelUnknown
			}
		}
		if sent {
			// 桶可能已经关闭新执行权但watch尚未确认，先保留独立未决和节点保护，再进入可能阻塞的诊断。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutCancel(result, err)
	}()
	s.recoverFanoutCancelCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 取消只依赖受检根身份，不读取分片正文或当前Worker定义；能力退役不能阻止先关闭桶入口。
	record, readErr := s.layout.readFanoutRoot(ctx, fanoutID, rootKey)
	if readErr != nil {
		completed = true
		if readErr == ErrLayoutContext {
			return nil, ErrLayoutContext
		}
		return nil, ErrFanoutCancelVerification
	}
	if record == nil {
		completed = true
		return &FanoutCancelResult{
			description: &FanoutCancelResultDescription{Code: FanoutCancelNotFound},
			observation: true,
		}, ErrFanoutCancelRejected
	}
	v := *record.description
	keys, args, planErr := s.fanoutCancelPlan(v, reason)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCancelRequest
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 普通根和桶不共享事务，当前桶脚本必须独立复验来源和不变身份；保护先于任何分片撤销或通知。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, protectFanoutCancelScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelUnknown
	} else {
		result, err = parseFanoutCancelReply(raw, v.ShardTotal)
	}
	completed = true
	return result, err
}

// fanoutCancelPlan 业务作用：将取消保护绑定原根不可变合同、完整运行参数及原原因，重复观察不重置游标或替换意图。
// 参数说明：
// - root：原来源有界读取并整体验证的根投影，不作为当前状态或执行许可。
// - reason：入口冻结的有界原始取消原因。
// 返回：同桶原root/watch两键和十七参数；身份或预算非法整体拒绝，不读取分片、不执行外部动作。
func (s *runtimeProfileState) fanoutCancelPlan(root FanoutRootRecordDescription, reason string) ([]string, []any, error) {
	if root.ShardTotal < 0 || int64(root.ShardTotal) > MaxSnapshotMembers {
		return nil, nil, ErrFanoutCancelRequest
	}
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, err := k.FanoutRoot(root.FanoutID)
	if err != nil {
		return nil, nil, err
	}
	indices, err := k.Fanout(root.Bucket)
	if err != nil {
		return nil, nil, err
	}
	codec, err := root.WireCodec.WireName()
	if err != nil {
		return nil, nil, err
	}
	policy, err := root.FailurePolicy.WireName()
	if err != nil {
		return nil, nil, err
	}
	parts := []string{
		root.FanoutID,
		root.RootRunID,
		strconv.FormatInt(int64(root.RootAttempt), 10),
		root.RootJobName,
		strconv.FormatUint(uint64(root.RootScheduleShard), 10),
		root.WorkerName,
		strconv.FormatInt(root.ContractRevision, 10),
		root.SchemaID,
		codec,
		strconv.FormatInt(int64(root.ShardTotal), 10),
		strconv.FormatInt(root.ReceiptTimeoutMillis, 10),
		strconv.FormatInt(int64(root.ReceiptMaxRetries), 10),
		policy,
		strconv.FormatInt(root.CreateDeadlineAt, 10),
		root.SchedulerQualifier,
		reason,
	}
	config, err := json.Marshal(s.description.Config)
	if err != nil {
		return nil, nil, err
	}
	keys := []string{rootKey, indices.Roots}
	identity := []string{"fanout_cancel_protection", s.layout.description.Fingerprint, string(config)}
	identity = append(identity, keys...)
	identity = append(identity, parts...)
	digest := framedJobDigest(identity...)
	parts = append(parts, hex.EncodeToString(digest[:]))
	args := make([]any, len(parts))
	for index, part := range parts {
		args[index] = part
	}
	return keys, args, nil
}

// parseFanoutCancelReply 业务作用：区分完整取消保护、已有根终态和确定拒绝，半回执不能被当作业务已排干。
// 参数说明：
// - raw：一次真实保护脚本的完整响应，不执行任意对象方法。
// - total：此前受检且在脚本内再次比较的原分片总数。
// 返回：严格同总数、规范时刻和合法游标的完整回执；畸形或矛盾整体Unknown，不交付部分保护证明。
func parseFanoutCancelReply(raw any, total int32) (*FanoutCancelResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 6 {
		return nil, ErrFanoutCancelUnknown
	}
	text, ok := fields[0].(string)
	if !ok || len(text) > 32 {
		return nil, ErrFanoutCancelUnknown
	}
	code, err := ParseFanoutCancelCode(text)
	if err != nil {
		return nil, ErrFanoutCancelUnknown
	}
	if code >= FanoutCancelNotFound {
		if len(fields) != 1 {
			return nil, ErrFanoutCancelUnknown
		}
		return &FanoutCancelResult{description: &FanoutCancelResultDescription{Code: code}}, ErrFanoutCancelRejected
	}
	if code == FanoutCancelAlreadyCompleted && len(fields) != 4 || code != FanoutCancelAlreadyCompleted && len(fields) != 6 {
		return nil, ErrFanoutCancelUnknown
	}
	stateText, ok := fields[1].(string)
	if !ok || len(stateText) > 32 {
		return nil, ErrFanoutCancelUnknown
	}
	state, err := ParseFanoutRootState(stateText)
	if err != nil {
		return nil, ErrFanoutCancelUnknown
	}
	values := make([]int64, len(fields)-2)
	for index, field := range fields[2:] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutCancelUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelUnknown
		}
		values[index] = value
	}
	if values[0] != int64(total) {
		return nil, ErrFanoutCancelUnknown
	}
	v := &FanoutCancelResultDescription{
		Code:       code,
		State:      state,
		ShardTotal: total,
	}
	if code == FanoutCancelAlreadyCompleted {
		if state != FanoutRootSucceeded && state != FanoutRootPartialFailed && state != FanoutRootFailed && state != FanoutRootCancelled || values[1] <= 0 {
			return nil, ErrFanoutCancelUnknown
		}
		v.RedisNow = values[1]
	} else {
		if state != FanoutRootCancelling || values[1] > int64(total) || values[2] <= 0 || values[3] < values[2] || code == FanoutCancelOK && (values[1] != 0 || values[2] != values[3]) {
			return nil, ErrFanoutCancelUnknown
		}
		v.CancelCursor, v.ProtectedAt, v.RedisNow = int32(values[1]), values[2], values[3]
	}
	return &FanoutCancelResult{description: v}, nil
}
