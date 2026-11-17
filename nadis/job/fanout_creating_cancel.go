package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
)

//go:embed lua/cancel_fanout_creating_batch.lua
var cancelFanoutCreatingBatchTemplate string

var cancelFanoutCreatingBatchScript = strings.Replace(cancelFanoutCreatingBatchTemplate, "-- CREATING_PUBLICATION_READER", readFanoutCreatingPublicationScript, 1)

// CancelFanoutCreatingBatch 业务作用：在原创建取消保护内有界取消真实成员并独立登记当前缺席责任，不以缺席生成业务终态记录。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原预算，覆盖真实发送、完整解释、defer及最终日志。
// - request：同私有来源及完整配置的原创建取消批次请求，包含全量预检观察及固定作用范围。
// 返回：完整本批动作或同原意图严格采用，确定拒绝沿ErrFanoutCancelApplyRejected与共同Code；已发后异常整体ErrFanoutCancelApplyUnknown并先保护Node。不重发、补半写、发布根终态或GC、完成普通根、证明旧业务退出或清除未知。
func (p *RuntimeProfile) CancelFanoutCreatingBatch(ctx context.Context, request *FanoutCreatingCancelBatchRequest) (result *FanoutCreatingCancelResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.publication == nil {
		return nil, ErrFanoutCancelApplyRequest
	}
	r := request.state
	if r.publication.batch.keyspace != s.layout.keyspace || r.publication.batch.config != s.description.Config {
		return nil, ErrFanoutCancelApplyRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCreatingCancel(nil, err)
		return nil, err
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutCreatingCancel(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCreatingCancel(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCreatingCancel(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCancelApplyRequest
			if sent {
				err = ErrFanoutCancelApplyUnknown
			}
		}
		if sent {
			// 物理取消与独立缺席账可能仅完成一部分，先保留未决并关闭准入，再进入可能阻塞的诊断。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutCreatingCancel(result, err)
	}()
	s.recoverFanoutCreatingCancelCapacity()
	keys, args, planErr := s.fanoutCreatingCancelPlan(r)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCancelApplyRequest
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 原全量观察只固定意图，任何首写前仍须同次复验全部控制及独立批次账，不能裁掉范围外责任。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, cancelFanoutCreatingBatchScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCancelApplyUnknown
	} else {
		result, err = parseFanoutCreatingCancelReply(raw, r.description, r.publication.batch.description, r.publication.batch.config)
	}
	completed = true
	return result, err
}

// fanoutCreatingCancelPlan 业务作用：沿原创建计划与取消保护固定全量门禁和本批作用材料，完整配置决定跨批共同账身份。
// 参数说明：
// - request：已经确认同私有来源及完整配置的原冻结批次。
// 返回：原5+N键和全量元数据/计划控制及五项动作参数；编码或派生不成立整体拒绝，不读取新时钟或改变持久状态。
func (s *runtimeProfileState) fanoutCreatingCancelPlan(request *fanoutCreatingCancelBatchRequestState) ([]string, []any, error) {
	publication := request.publication
	v, err := (&FanoutCreatingCancelBatchRequest{state: request}).Description()
	if err != nil {
		return nil, nil, ErrFanoutCancelApplyRequest
	}
	_, args, err := s.fanoutCancelMetadataPlan(v.Publication.Batch.Root, v.Publication.Batch.Root.ShardTotal)
	if err != nil {
		return nil, nil, ErrFanoutCancelApplyRequest
	}
	control, err := s.fanoutCreatingPublicationPlan(publication.plan)
	if err != nil {
		return nil, nil, ErrFanoutCancelApplyRequest
	}
	_, protection, err := s.fanoutCancelPlan(v.Publication.Batch.Root, v.Publication.Batch.Root.CancelReason)
	if err != nil {
		return nil, nil, ErrFanoutCancelApplyRequest
	}
	body, err := json.Marshal(v)
	if err != nil || len(body) > MaxFanoutCancelApplyBytes {
		return nil, nil, ErrFanoutCancelApplyRequest
	}
	config, err := json.Marshal(publication.batch.config)
	if err != nil {
		return nil, nil, ErrFanoutCancelApplyRequest
	}
	ledger := framedJobDigest("fanout_creating_cancel_ledger", s.layout.description.Fingerprint, s.description.Fingerprint, string(config), publication.plan.description.PlanDigest, protection[16].(string))
	args = append(args,
		control,
		string(body),
		request.description.IntentDigest,
		hex.EncodeToString(ledger[:]),
		strconv.FormatInt(int64(publication.batch.config.FanoutCleanupBatchSize), 10),
		strconv.FormatInt(publication.batch.config.MinScanIntervalMillis, 10),
	)
	return append([]string(nil), request.description.Keys...), args, nil
}

// parseFanoutCreatingCancelReply 业务作用：整体核对本批物理取消和独立缺席记账确认，部分回执不能成为责任已经登记的证明。
// 参数说明：
// - raw：同次真实动作的完整响应，不调用任意对象方法。
// - request：固定原范围及物理、缺席和已有取消数量。
// - observation：原全量观察，限定保护及历史时刻。
// - config：原完整配置，限定精确再扫描间隔。
// 返回：完整已知动作或单项确定拒绝；未知、畸形、计数或时序矛盾整体ErrFanoutCancelApplyUnknown，不交付前缀或重新发送。
func parseFanoutCreatingCancelReply(raw any, request FanoutCreatingCancelBatchRequestDescription, observation FanoutCancelBatchDescription, config RuntimeConfig) (*FanoutCreatingCancelResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 10 {
		return nil, ErrFanoutCancelApplyUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCancelApplyUnknown
	}
	code, err := ParseFanoutCancelApplyCode(name)
	if err != nil {
		return nil, ErrFanoutCancelApplyUnknown
	}
	if code != FanoutCancelApplyOK && code != FanoutCancelApplyAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutCancelApplyUnknown
		}
		return &FanoutCreatingCancelResult{description: &FanoutCreatingCancelResultDescription{Code: code}}, ErrFanoutCancelApplyRejected
	}
	if len(fields) != 10 {
		return nil, ErrFanoutCancelApplyUnknown
	}
	var values [10]int64
	for index := 1; index < len(fields); index++ {
		text, ok := fields[index].(string)
		if !ok || text == "" {
			return nil, ErrFanoutCancelApplyUnknown
		}
		values[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelApplyUnknown
		}
	}
	if values[1] != int64(request.BatchIndex) || values[2] != int64(request.Start) || values[3] != int64(request.Count) || values[4] != int64(request.PresentCount-request.AlreadyCancelledCount) || values[5] != int64(request.AbsentCount) || values[6] != int64(request.AlreadyCancelledCount) || values[7] < observation.RedisNow || values[7] < observation.ProtectedAt || values[9] < values[7] || config.MinScanIntervalMillis > MaxPersistentInteger-values[7] || values[8] != values[7]+config.MinScanIntervalMillis {
		return nil, ErrFanoutCancelApplyUnknown
	}
	return &FanoutCreatingCancelResult{description: &FanoutCreatingCancelResultDescription{
		Code:             code,
		BatchIndex:       int32(values[1]),
		Start:            int32(values[2]),
		Count:            int32(values[3]),
		Cancelled:        int32(values[4]),
		AbsentRegistered: int32(values[5]),
		AlreadyCancelled: int32(values[6]),
		AppliedAt:        values[7],
		NextWatchAt:      values[8],
		RedisNow:         values[9],
	}}, nil
}
