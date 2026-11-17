package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

var (
	ErrFanoutCancelReconciliationRead     = errors.New("nadis/job: cancellation reconciliation observation unavailable")
	ErrFanoutCancelReconciliationRejected = errors.New("nadis/job: cancellation reconciliation observation refused")
)

//go:embed lua/read_fanout_cancel_reconciliation_root.lua
var readFanoutCancelReconciliationRootScript string

// ReadFanoutCancelReconciliationRoot 业务作用：沿真实取消完成链只读复验普通根持久完成及原交接历史，为后续独立桶对账保留当前观察。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原调用预算，覆盖真实I/O、完整解释、defer及最终日志。
// - request：同私有来源及完整配置的冻结对账请求，保留真实普通根收尾结果与具体原证据链。
// 返回：完整只读证据或仅Code的确定拒绝；读取异常不产生持久Unknown，不重放收尾或交接。后继及定义可合法推进，本入口不访问桶、发布reconciledAt、开放GC、清旧未知或证明业务真实退出。
func (p *RuntimeProfile) ReadFanoutCancelReconciliationRoot(ctx context.Context, request *FanoutCancelReconciliationRequest) (proof *FanoutCancelReconciliationRootProof, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.keyspace != s.layout.keyspace || request.state.config != s.description.Config {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	r := request.state
	if err = layoutCallContext(ctx); err != nil {
		s.observeFanoutReconciliationRoot(nil, err)
		return nil, err
	}
	keys, args, planErr := s.fanoutCancelReconciliationRootPlan(r)
	if planErr != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutReconciliationRoot(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			proof, err = nil, ErrFanoutCancelReconciliationRead
		}
		s.observeFanoutReconciliationRoot(proof, err)
	}()
	s.recoverFanoutReconciliationRootCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 观察只能借已有运行合同，缺席marker不能因复验而被补建或替换。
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
		return nil, ErrFanoutCancelReconciliationRead
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 只读取原父根保存的完成材料，不重放原收尾脚本，也不重新要求后继停留在刚交接状态。
	raw, commandErr := s.layout.source.client.Eval(ctx, readFanoutCancelReconciliationRootScript, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutCancelReconciliationRead
		if ctx.Err() != nil {
			err = ErrLayoutContext
		}
	} else {
		proof, err = parseFanoutCancelReconciliationRoot(raw, r)
	}
	completed = true
	return proof, err
}

// fanoutCancelReconciliationRootPlan 业务作用：从三类原真实链派生同槽只读门禁，保持完整准备或等待材料及全部已知普通根历史。
// 参数说明：
// - r：已校验同来源及完整参数的原对账请求，不从公开值重建私有链。
// 返回：九键与六十一参数；缺少唯一原完成链或派生失败拒绝。规划不访问Redis或重新计时。
func (s *runtimeProfileState) fanoutCancelReconciliationRootPlan(r *fanoutCancelReconciliationRequestState) ([]string, []any, error) {
	var keys []string
	var control []any
	var business [11]string
	var err error
	switch {
	case r.physical != nil && r.creating == nil && r.absent == nil:
		c := r.physical
		business = c.request.description.Arguments
		if c.waiting != nil && c.creating == nil {
			_, _, keys, control, err = s.fanoutRootWaitingPlan(c.waiting)
		} else if c.creating != nil && c.waiting == nil {
			keys, control, err = s.fanoutCreatingRootCancelPlan(c.request, c.creating)
		} else {
			return nil, nil, ErrFanoutCancelReconciliationRequest
		}
	case r.creating != nil && r.physical == nil && r.absent == nil:
		c := r.creating
		business = c.request.description.Arguments
		keys, control, err = s.fanoutCreatingRootCancelControl(c.request.description.Keys, business, c.beginning)
	case r.absent != nil && r.physical == nil && r.creating == nil:
		c := r.absent
		business = c.request.description.Arguments
		keys, control, err = s.fanoutCreatingRootCancelControl(c.request.description.Keys, business, c.beginning)
	default:
		return nil, nil, ErrFanoutCancelReconciliationRequest
	}
	if err != nil || len(keys) != 9 || len(control) != 37 {
		return nil, nil, ErrFanoutCancelReconciliationRequest
	}
	args := append(make([]any, 0, 61), control...)
	for _, value := range business {
		args = append(args, value)
	}
	v := r.description
	ack := v.RootConfirmation
	state, err := ack.State.WireName()
	if err != nil {
		return nil, nil, ErrFanoutCancelReconciliationRequest
	}
	origin, err := v.RootOrigin.WireName()
	if err != nil {
		return nil, nil, ErrFanoutCancelReconciliationRequest
	}
	delegated := "0"
	if ack.ReapingDelegated {
		delegated = "1"
	}
	args = append(args,
		v.RootIntentDigest,
		state,
		ack.ResultCode,
		strconv.FormatInt(ack.FinishedAt, 10),
		strconv.FormatInt(ack.ExpireAt, 10),
		ack.CompletionID,
		strconv.FormatInt(ack.RedisNow, 10),
		strconv.FormatInt(ack.ProcessedQueuedRuns, 10),
		strconv.FormatInt(ack.CancelledQueuedRuns, 10),
		ack.HandedOffRunID,
		delegated,
		strconv.FormatInt(ack.WakeDelayMillis, 10),
		origin,
	)
	return keys, args, nil
}

// parseFanoutCancelReconciliationRoot 业务作用：整体解释普通根只读确认，未知或部分回包不能交付下一阶段所需的私有观察。
// 参数说明：
// - raw：真实只读脚本的完整回执，不调用任意对象方法。
// - r：原私有请求，限定已知普通根时刻及是否存在原交接见证。
// 返回：完整当前证据或单字段固定拒绝；畸形、时刻回退或见证形状不符整体读取失败，不制造持久Unknown。
func parseFanoutCancelReconciliationRoot(raw any, r *fanoutCancelReconciliationRequestState) (*FanoutCancelReconciliationRootProof, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return nil, ErrFanoutCancelReconciliationRead
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCancelReconciliationRead
	}
	code, err := ParseFanoutRootCancelCode(name)
	if err != nil {
		return nil, ErrFanoutCancelReconciliationRead
	}
	switch code {
	case FanoutRootCancelOK:
	case FanoutRootCancelNotWaiting, FanoutRootCancelNotCreating, FanoutRootCancelIdentityMismatch, FanoutRootCancelStaleOwner, FanoutRootCancelFencingRegression, FanoutRootCancelStorageMismatch, FanoutRootCancelIntentMismatch, FanoutRootCancelClockMismatch, FanoutRootCancelRetentionLimit, FanoutRootCancelLimit:
		if len(fields) != 1 {
			return nil, ErrFanoutCancelReconciliationRead
		}
		return &FanoutCancelReconciliationRootProof{description: &FanoutCancelReconciliationRootProofDescription{Code: code}}, ErrFanoutCancelReconciliationRejected
	default:
		return nil, ErrFanoutCancelReconciliationRead
	}
	if len(fields) != 3 {
		return nil, ErrFanoutCancelReconciliationRead
	}
	nowText, ok := fields[1].(string)
	if !ok {
		return nil, ErrFanoutCancelReconciliationRead
	}
	now, err := runRecordInteger(nowText)
	if err != nil || now <= 0 || now < r.description.RootConfirmation.RedisNow || now >= r.description.RootConfirmation.ExpireAt {
		return nil, ErrFanoutCancelReconciliationRead
	}
	digest, ok := fields[2].(string)
	if !ok || r.description.RootConfirmation.ProcessedQueuedRuns == 0 && digest != "" ||
		r.description.RootConfirmation.ProcessedQueuedRuns != 0 && (len(digest) != 40 || strings.Trim(digest, "0123456789abcdef") != "") {
		return nil, ErrFanoutCancelReconciliationRead
	}
	return &FanoutCancelReconciliationRootProof{
		description: &FanoutCancelReconciliationRootProofDescription{
			Code:                FanoutRootCancelOK,
			RequestIntentDigest: r.description.IntentDigest,
			RedisNow:            now,
			HandoffDigest:       digest,
		},
		request: r,
	}, nil
}
