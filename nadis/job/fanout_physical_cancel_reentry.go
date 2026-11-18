package job

import (
	"context"
	_ "embed"
	"github.com/redis/go-redis/v9"
	"strconv"
	"strings"
	"time"
)

//go:embed lua/begin_fanout_after_physical_cancel_cleanup.lua
var beginFanoutAfterPhysicalCancelCleanupTemplate string

var beginFanoutAfterPhysicalCancelCleanupScript = strings.NewReplacer(
	"-- PHYSICAL_REENTRY_NORMAL_BEGIN", beginFanoutScript,
	"-- PHYSICAL_REENTRY_CLEANED_READER", cleanupPhysicalCancelBatchScript,
).Replace(beginFanoutAfterPhysicalCancelCleanupTemplate)

// BeginFanoutAfterPhysicalCancelCleanup 业务作用：沿当前普通根证明与真实全物理末批栅栏建立同身份的新代次，规范根在替换期间始终完整存在。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的整次预算，包含全量编码、原根证明、桶动作、解释、defer及日志。
// - request：本私有来源和完整配置下，真实末批回收确认与更高token新Begin冻结的独立请求。
// 返回：完整OK或严格ADOPTED继续原Add/Commit；首写前拒绝不替换，已发送异常Unknown并先保护Node。暂存或部分watch不补，不重设窗口、不清旧未知或授予旧协调器同源并行资格。
// 采用边界：新根仅允许正常Begin与Add控制和新成员数以内的批次标记，额外旧阶段或未知字段拒绝且不补写。
func (p *RuntimeProfile) BeginFanoutAfterPhysicalCancelCleanup(ctx context.Context, request *FanoutPhysicalCancelReentryRequest) (result *FanoutBeginResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.beginning == nil || request.state.completed == nil || request.state.completed.plan == nil || request.state.completed.plan.cleanup == nil || request.state.completed.plan.cleanup.reconciled == nil {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	reentry := request.state
	r := reentry.beginning
	if r.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config ||
		r.prepared.config != s.description.Config || reentry.completed.plan.cleanup.reconciled.keyspace != s.layout.keyspace ||
		reentry.completed.plan.cleanup.reconciled.config != s.description.Config {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observePhysicalCancelReentry(nil, err)
		return nil, err
	}
	deadline := r.description.PreparedDeadlineAt
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observePhysicalCancelReentry(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutBeginVerification
			if sent {
				err = ErrFanoutBeginUnknown
			}
		}
		if sent {
			// 桶发布未知可能已经产生跨槽恢复入口，任务共同保护必须先于低层输出，不能靠元数据注销清账。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observePhysicalCancelReentry(result, err)
	}()
	proofKeys, proofArgs, proofErr := s.fanoutRootPreparePlan(r.prepared)
	if proofErr != nil {
		completed = true
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	rootDigest := proofArgs[17].(string)
	proofArgs = append(proofArgs, strconv.FormatInt(deadline, 10))
	keys, args, planErr := s.fanoutPhysicalCancelReentryPlan(reentry, rootDigest)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	s.recoverPhysicalCancelReentryCapacity()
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
		return nil, ErrFanoutBeginVerification
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	proofStarted := time.Now()
	raw, commandErr := s.layout.source.client.Eval(ctx, verifyFanoutBeginScript, proofKeys, proofArgs...).Result()
	if commandErr != nil {
		completed = true
		return nil, ErrFanoutBeginVerification
	}
	proof, result, err := parseFanoutBeginProof(raw, deadline, r.config.FanoutCreateTimeoutMillis)
	if err != nil {
		completed = true
		return result, err
	}
	safety := r.config.RenewRTTAllowanceMillis + r.config.ClockDriftAllowanceMillis
	usable := proof.CreateDeadlineAt - proof.RedisNow - safety
	if usable <= 0 || time.Since(proofStarted) >= time.Duration(usable)*time.Millisecond {
		completed = true
		return &FanoutBeginResult{
			description: &FanoutBeginResultDescription{Code: FanoutBeginDeadlineExpired},
			rootProof:   true,
		}, ErrFanoutBeginRejected
	}
	rpc, cancel := context.WithDeadline(ctx, proofStarted.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err := layoutCallContext(rpc); err != nil {
		completed = true
		return nil, err
	}
	// 原根证明与桶不处同槽，桶须再核对原截止；这里只发布创建意图，后续每个阶段仍须复验自身权威。
	sent = true
	raw, commandErr = s.layout.source.client.Eval(rpc, beginFanoutAfterPhysicalCancelCleanupScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutBeginUnknown
	} else {
		result, err = parseFanoutBeginReply(raw, deadline, r.config.FanoutCreateTimeoutMillis)
		if err == nil && result.description.RedisNow < reentry.description.PreviousConfirmation.RedisNow {
			result, err = nil, ErrFanoutBeginUnknown
		}
		if err == nil {
			result.begun = r
		}
	}
	completed = true
	return result, err
}

// fanoutPhysicalCancelReentryPlan 业务作用：由真实最终批确认派生只读物理栅栏复验，并追加新代合同和同槽暂存坐标，不转换其它取消来源。
// 参数说明：
// - r：已核对本私有来源和完整配置的新旧代次请求。
// - rootDigest：沿新准备请求派生的原普通根证明摘要。
// 返回：原7+N与末批inbox加固定暂存键、旧40及新20和四项控制共64参数；调用者须先取得Source以覆盖原快照摘要和完整规划，不访问Redis或延长窗口。
func (s *runtimeProfileState) fanoutPhysicalCancelReentryPlan(r *fanoutPhysicalCancelReentryRequestState, rootDigest string) ([]string, []any, error) {
	if r == nil || r.completed == nil || r.completed.plan == nil || r.beginning == nil {
		return nil, nil, ErrFanoutPhysicalCancelReentryRequest
	}
	known := r.completed
	ack := r.description.PreviousConfirmation
	batch := &FanoutPhysicalCancelCleanupBatchRequest{
		state:       known.plan,
		description: known.batch,
	}
	previous := &fanoutPhysicalCleanupPrevious{
		description: ack,
		confirmed:   known,
	}
	keys, args, _, err := s.fanoutPhysicalCleanupPacket(batch, previous)
	if err != nil || len(args) != 40 || len(keys) != 7+int(ack.ShardTotal)+int(ack.Count) || !ack.Completed {
		return nil, nil, ErrFanoutPhysicalCancelReentryRequest
	}
	keys = append(keys, keys[0]+":reentry")
	args = append(args, s.fanoutBeginArguments(r.beginning, rootDigest)...)
	args = append(args, strconv.FormatInt(ack.BatchCompletedAt, 10), strconv.FormatInt(ack.RedisNow, 10), strconv.FormatInt(r.description.NextAttemptToken, 10), r.description.IntentDigest)
	return keys, args, nil
}
