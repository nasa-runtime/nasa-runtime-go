package job

import (
	"context"
	_ "embed"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/begin_fanout_after_cleanup.lua
var beginFanoutAfterCleanupTemplate string

var beginFanoutAfterCleanupScript = strings.NewReplacer(
	"-- FANOUT_REENTRY_NORMAL_BEGIN", beginFanoutScript,
	"-- FANOUT_REENTRY_CLEANED_READER", cleanupAbsentCreationCancelScript,
).Replace(beginFanoutAfterCleanupTemplate)

// BeginFanoutAfterCleanup 业务作用：以当前普通根证明和已知完整旧回收栅栏建立同身份的新代次，原子替换期间规范根始终存在。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的整次预算，包含原根证明、桶命令、解释及最终日志。
// - request：本私有来源及完整配置下真实旧GC确认与更高token的新Begin共同冻结的请求。
// 返回：完整OK或只读ADOPTED继续原Add/Commit私有链；根证明不可用不发送桶动作，桶发送后异常为Unknown并先保护Node。暂存或部分watch不补齐，不重设窗口、不清旧未知，不授予旧协调器同源并行资格。
// 采用边界：新根仅允许正常Begin与Add控制和新成员数以内的批次标记，额外旧阶段或未知字段拒绝且不补写。
func (p *RuntimeProfile) BeginFanoutAfterCleanup(ctx context.Context, request *FanoutReentryRequest) (result *FanoutBeginResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.beginning == nil || request.state.cleaned == nil {
		return nil, ErrFanoutReentryRequest
	}
	reentry := request.state
	r := reentry.beginning
	if r.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config ||
		r.prepared.config != s.description.Config || reentry.cleaned.reconciled.keyspace != s.layout.keyspace ||
		reentry.cleaned.reconciled.config != s.description.Config {
		return nil, ErrFanoutReentryRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutReentry(nil, err)
		return nil, err
	}
	proofKeys, proofArgs, err := s.fanoutRootPreparePlan(r.prepared)
	if err != nil {
		return nil, ErrFanoutReentryRequest
	}
	deadline := r.description.PreparedDeadlineAt
	rootDigest := proofArgs[17].(string)
	proofArgs = append(proofArgs, strconv.FormatInt(deadline, 10))
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutReentry(nil, ErrSourceBusy)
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
		s.observeFanoutReentry(result, err)
	}()
	keys, args, planErr := s.fanoutReentryPlan(reentry, rootDigest)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutReentryRequest
	}
	s.recoverFanoutReentryCapacity()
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
	raw, commandErr = s.layout.source.client.Eval(rpc, beginFanoutAfterCleanupScript, keys, args...).Result()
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

// fanoutReentryPlan 业务作用：保留旧回收完整范围与新创建合同，只追加固定同槽暂存坐标和已知GC下界。
// 参数说明：
// - r：已核对本私有来源与完整配置的新旧代次请求。
// - rootDigest：当前根证明沿原新准备请求计算的摘要。
// 返回：旧7+N键及固定暂存键、旧52项和新20项及四项控制参数；纯内存不访问Redis或延长窗口。
func (s *runtimeProfileState) fanoutReentryPlan(r *fanoutReentryRequestState, rootDigest string) ([]string, []any, error) {
	keys, args, err := s.absentCreationCancelCleanupPlan(r.cleaned)
	if err != nil || len(args) != 52 || len(keys) < 8 {
		return nil, nil, ErrFanoutReentryRequest
	}
	keys = append(keys, keys[0]+":reentry")
	args = append(args, s.fanoutBeginArguments(r.beginning, rootDigest)...)
	ack := r.description.PreviousConfirmation
	args = append(args, strconv.FormatInt(ack.CleanedAt, 10), strconv.FormatInt(ack.RedisNow, 10),
		strconv.FormatInt(r.description.NextAttemptToken, 10), r.description.IntentDigest)
	return keys, args, nil
}
