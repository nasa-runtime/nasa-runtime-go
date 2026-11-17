package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

var ErrFanoutCancelCleanupUnknown = errors.New("nadis/job: cancellation cleanup outcome unknown")

//go:embed lua/cleanup_absent_creation_cancel.lua
var cleanupAbsentCreationCancelTemplate string

var cleanupAbsentCreationCancelScript = strings.Replace(cleanupAbsentCreationCancelTemplate, "-- ABSENT_CREATION_CLEANUP_CURRENT_READER", markAbsentCreationCancelReconciledScript, 1)

// CleanupFanoutAbsentCreationCancel 业务作用：在原整桶缺席取消已完整对账且原保留期到达后释放桶载荷，保留阻止原创建链重建的持久控制根；同源写入者须共同遵守当前增强合同。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖规划、真实I/O、解释、defer及日志。
// - request：同私有来源及完整配置、只含真实独立整桶缺席链的清理请求，不接受其它两类取消来源。
// 返回：完整CLEANED或同原意图只读采用，未到期及确定拒绝不写入；命令已发异常整体Unknown并先保护Node。不删除控制根、触碰共享inbox、重新计时、自动重发、清旧未知或开放同身份重新创建。
func (p *RuntimeProfile) CleanupFanoutAbsentCreationCancel(ctx context.Context, request *FanoutCancelCleanupRequest) (result *FanoutCancelCleanupResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.reconciled == nil {
		return nil, ErrFanoutCancelCleanupRequest
	}
	r := request.state
	// 独立缺席从未授予物理片的删除权，不能把其它取消来源借共同描述转换进本入口。
	if r.reconciled.keyspace != s.layout.keyspace || r.reconciled.config != s.description.Config ||
		r.reconciled.absent == nil || r.reconciled.physical != nil || r.reconciled.creating != nil {
		return nil, ErrFanoutCancelCleanupRequest
	}
	if err = layoutCallContext(ctx); err != nil {
		s.observeAbsentCreationCleanup(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeAbsentCreationCleanup(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCancelCleanupRead
			if sent {
				err = ErrFanoutCancelCleanupUnknown
			}
		}
		if sent {
			// 回收保护或载荷释放可能已经发生，先关闭共同准入并保留未决，再进入可能阻塞的最终日志。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeAbsentCreationCleanup(result, err)
	}()
	keys, args, planErr := s.absentCreationCancelCleanupPlan(r)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCancelCleanupRequest
	}
	s.recoverAbsentCreationCleanupCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	marker, markerErr := s.layout.source.client.Get(ctx, s.marker).Result()
	if ctx.Err() != nil {
		completed = true
		return nil, ErrLayoutContext
	}
	if markerErr != nil {
		completed = true
		if markerErr == redis.Nil {
			return nil, ErrLayoutUnconfirmed
		}
		return nil, ErrFanoutCancelCleanupRead
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 同次桶Lua先完整复验原当前标记及全部缺席，再进入回收保护；原ACK不能替代当前门禁。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, cleanupAbsentCreationCancelScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelCleanupUnknown
	} else {
		result, err = parseFanoutCancelCleanupResult(raw, r)
	}
	completed = true
	return result, err
}

// absentCreationCancelCleanupPlan 业务作用：保留独立取消完整PEEK计划并追加冻结确认、原token和运行合同，不增加清理目标或证明窗口。
// 参数说明：
// - r：同来源及完整配置下保留真实整桶缺席链的清理请求。
// 返回：原7+N键和52参数；纯规划不读取时钟或访问Redis，不把缺席成员变成物理删除目标。
func (s *runtimeProfileState) absentCreationCancelCleanupPlan(r *fanoutCancelCleanupRequestState) ([]string, []any, error) {
	b := fanoutCancelCleanupBeginning(r.reconciled)
	if b == nil {
		return nil, nil, ErrFanoutCancelCleanupRequest
	}
	keys, args, err := s.absentCreationCancelReconciliationPlan(r.reconciled)
	if err != nil || len(args) != 42 {
		return nil, nil, ErrFanoutCancelCleanupRequest
	}
	v, ack := r.description, r.description.Confirmation
	runtimeDigest := framedJobDigest("fanout_cleanup_runtime", s.description.Fingerprint)
	args = append(args,
		v.IntentDigest,
		strconv.FormatInt(ack.RedisNow, 10),
		strconv.FormatInt(ack.ReconciledAt, 10),
		strconv.FormatInt(ack.RootObservedAt, 10),
		ack.RootHandoffDigest,
		strconv.FormatInt(ack.ProofWindowMillis, 10),
		strconv.FormatInt(ack.ExpireAt, 10),
		ack.EvidenceDigest,
		strconv.FormatInt(b.prepared.description.AttemptToken, 10),
		hex.EncodeToString(runtimeDigest[:]),
	)
	return keys, args, nil
}

// parseFanoutCancelCleanupResult 业务作用：整体核对回收首次完成、固定到期与全量缺席范围，前缀或畸形回包不能结清可能已发生的释放。
// 参数说明：
// - raw：一次真实回收命令的完整回执，不调用任意对象方法。
// - r：原清理请求及完整已知标记，限定原范围和观察下界。
// 返回：完整已知结果或封闭未到期/拒绝；其它整体Unknown，不自动重发或补齐部分回收。
func parseFanoutCancelCleanupResult(raw any, r *fanoutCancelCleanupRequestState) (*FanoutCancelCleanupResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 6 {
		return nil, ErrFanoutCancelCleanupUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCancelCleanupUnknown
	}
	code, err := ParseFanoutCancelCleanupCode(name)
	if err != nil {
		return nil, ErrFanoutCancelCleanupUnknown
	}
	if code == FanoutCancelCleanupRefused {
		if len(fields) != 2 {
			return nil, ErrFanoutCancelCleanupUnknown
		}
		reason, ok := fields[1].(string)
		if !ok || len(reason) > 32 {
			return nil, ErrFanoutCancelCleanupUnknown
		}
		refusal, err := ParseFanoutCancelReconciliationCode(reason)
		if err != nil || refusal <= FanoutCancelReconciliationRootRejected {
			return nil, ErrFanoutCancelCleanupUnknown
		}
		return &FanoutCancelCleanupResult{description: &FanoutCancelCleanupResultDescription{
			Code:        code,
			RefusalCode: refusal,
		}}, ErrFanoutCancelCleanupRejected
	}
	if code == FanoutCancelCleanupNotDue {
		if len(fields) != 3 {
			return nil, ErrFanoutCancelCleanupUnknown
		}
		var times [2]int64
		for index := range times {
			text, ok := fields[index+1].(string)
			if !ok {
				return nil, ErrFanoutCancelCleanupUnknown
			}
			times[index], err = runRecordInteger(text)
			if err != nil {
				return nil, ErrFanoutCancelCleanupUnknown
			}
		}
		if times[0] != r.description.Confirmation.ExpireAt || times[1] < r.description.Confirmation.RedisNow || times[1] >= times[0] {
			return nil, ErrFanoutCancelCleanupUnknown
		}
		return &FanoutCancelCleanupResult{description: &FanoutCancelCleanupResultDescription{
			Code:     code,
			ExpireAt: times[0],
			RedisNow: times[1],
		}}, ErrFanoutCancelCleanupRejected
	}
	if len(fields) != 6 || fields[5] != r.description.IntentDigest {
		return nil, ErrFanoutCancelCleanupUnknown
	}
	var numbers [4]int64
	for index := range numbers {
		text, ok := fields[index+1].(string)
		if !ok {
			return nil, ErrFanoutCancelCleanupUnknown
		}
		numbers[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelCleanupUnknown
		}
	}
	ack := r.description.Confirmation
	if numbers[0] < ack.RedisNow || numbers[0] < ack.ExpireAt || numbers[2] < numbers[0] ||
		numbers[1] != ack.ExpireAt || numbers[3] != int64(r.description.ShardTotal) ||
		code == FanoutCancelCleanupOK && numbers[0] != numbers[2] {
		return nil, ErrFanoutCancelCleanupUnknown
	}
	return &FanoutCancelCleanupResult{
		description: &FanoutCancelCleanupResultDescription{
			Code:                code,
			RequestIntentDigest: r.description.IntentDigest,
			CleanedAt:           numbers[0],
			ExpireAt:            numbers[1],
			RedisNow:            numbers[2],
			ShardTotal:          int32(numbers[3]),
		},
		confirmed: r,
	}, nil
}
