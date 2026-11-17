package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

//go:embed lua/verify_fanout_absent_creation_cancel_root.lua
var verifyFanoutAbsentCreationCancelRootTemplate string

var verifyFanoutAbsentCreationCancelRootScript = strings.Replace(verifyFanoutAbsentCreationCancelRootTemplate, "-- ABSENT_CREATION_CANCEL_FINALIZATION_READER", finalizeAbsentFanoutCreationCancelScript, 1)

// FinishFanoutAbsentCreationCancelRoot 业务作用：先只读复验独立整桶缺席取消桶的完整最终后置，再沿原Prepare权威完成普通创建根及有界串行交接。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖两阶段真实I/O、整体解释、defer及最终日志。
// - request：同私有来源及完整配置的独立普通根请求，保留真实整桶缺席取消最终确认与全部原责任证据。
// - beginning：原真实Begin及Prepare，限定原普通owner/token、完整创建选择和固定截止。
// 返回：完整普通根终态及最多100项队首交接，或同原意图严格采用；桶复验失败不发送普通根，也不产生持久Unknown。普通根已发异常沿共同Unknown先保护Node，不补半写、清除旧未知、标记对账或证明旧业务已退出。
func (p *RuntimeProfile) FinishFanoutAbsentCreationCancelRoot(ctx context.Context, request *FanoutAbsentCreationCancelRootRequest, beginning *FanoutBeginRequest) (result *FanoutAbsentCreationCancelRootResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || beginning == nil || beginning.state == nil {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	r, b := request.state, beginning.state
	if r.finalized == nil || r.finalized.barrier == nil || r.finalized.barrier.beginning == nil {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	original := r.finalized.barrier.beginning
	// 原Begin选择和原普通准备权威都必须相同，另一owner/token或相同根身份下的不同定义不能借桶终态取得回填权。
	if original == nil || r.finalized.barrier.beginning.prepared.declaration.keyspace != s.layout.keyspace || r.finalized.config != s.description.Config || r.finalized.barrier.config != s.description.Config ||
		b.config != s.description.Config || b.prepared.config != s.description.Config ||
		b.prepared.declaration.config != s.description.Config || b.prepared.declaration.keyspace != s.layout.keyspace ||
		b.description != original.description || b.prepared.description != original.prepared.description ||
		b.prepared.declaration.description != original.prepared.declaration.description ||
		r.description.FanoutID != b.description.FanoutID || r.description.RootRunID != b.description.RootRunID ||
		r.description.RootAttempt != b.description.RootAttempt || r.description.RootJobName != b.description.RootJobName ||
		r.description.RootScheduleShard != b.description.RootScheduleShard || r.description.FanoutBucket != b.description.Bucket {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutAbsentCreationCancelRoot(nil, err, false)
		return nil, err
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutAbsentCreationCancelRoot(nil, err, false)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutAbsentCreationCancelRoot(nil, err, false)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutAbsentCreationCancelRoot(nil, ErrSourceBusy, false)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutRootCancelVerification
			if sent {
				err = ErrFanoutRootCancelUnknown
			}
		}
		if sent {
			// 普通根可能已终态或交接，先关闭共同准入并保留独立未决，日志和元数据注销不能替代清账。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutAbsentCreationCancelRoot(result, err, sent)
	}()
	s.recoverFanoutAbsentCreationCancelRootCapacity()
	proofKeys, proofArgs, planErr := s.fanoutAbsentCreationCancelFinalizationPlan(r.finalized)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	keys, controlArgs, planErr := s.fanoutCreatingRootCancelControl(r.description.Keys, r.description.Arguments, b)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	material, planErr := json.Marshal(struct {
		Request      FanoutAbsentCreationCancelRootRequestDescription
		Beginning    FanoutBeginRequestDescription
		Definition   DefinitionDescription
		HandoffLimit int
	}{
		Request:      r.description,
		Beginning:    b.description,
		Definition:   b.prepared.declaration.definition.description,
		HandoffLimit: 100,
	})
	if planErr != nil {
		completed = true
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	digest := framedJobDigest("finish_fanout_absent_creation_cancel_root", string(material))
	intent := hex.EncodeToString(digest[:])
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	deadline, hasDeadline := ctx.Deadline()
	proofWindow := int64((time.Until(deadline) + time.Millisecond - 1) / time.Millisecond)
	if !hasDeadline || proofWindow <= 0 {
		completed = true
		return nil, ErrLayoutContext
	}
	// 外层CANCELLED门禁封闭最终桶首写，只读复验不成立或实际预算失效时不取得普通根发送许可。
	raw, readErr := s.layout.source.client.Eval(ctx, verifyFanoutAbsentCreationCancelRootScript, proofKeys, proofArgs...).Result()
	if readErr != nil || layoutCallContext(ctx) != nil {
		completed = true
		if ctx.Err() != nil {
			return nil, ErrLayoutContext
		}
		return nil, ErrFanoutRootCancelVerification
	}
	bucket, proofErr := parseAbsentFanoutCreationCancelFinalizationReply(raw, r.finalized)
	if proofErr == ErrFanoutCancelFinalizationRejected && bucket != nil {
		completed = true
		return &FanoutAbsentCreationCancelRootResult{description: &FanoutAbsentCreationCancelRootResultDescription{
			Code:              FanoutRootCancelBucketRejected,
			BucketRefusalCode: bucket.description.Code,
		}}, ErrFanoutRootCancelRejected
	}
	if proofErr != nil || bucket == nil || bucket.description.Code != FanoutCancelFinalizationAdopted {
		completed = true
		return nil, ErrFanoutRootCancelVerification
	}
	// 当前只读采用只会改变结局类别和观察时刻，不能替换原真实确认的事件、固定期限或责任分类。
	observed := *bucket.description
	observed.Code, observed.RedisNow = r.description.Confirmation.Code, r.description.Confirmation.RedisNow
	refusal := FanoutCancelFinalizationStale
	if bucket.description.RedisNow < r.description.Confirmation.RedisNow {
		refusal = FanoutCancelFinalizationClockMismatch
	}
	if observed != r.description.Confirmation || refusal == FanoutCancelFinalizationClockMismatch {
		completed = true
		return &FanoutAbsentCreationCancelRootResult{description: &FanoutAbsentCreationCancelRootResultDescription{
			Code:              FanoutRootCancelBucketRejected,
			BucketRefusalCode: refusal,
		}}, ErrFanoutRootCancelRejected
	}
	rootState, stateErr := r.description.RootState.WireName()
	if stateErr != nil {
		completed = true
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	args := make([]any, 0, 59)
	for _, value := range r.description.Arguments {
		args = append(args, value)
	}
	args = append(args, intent)
	args = append(args, controlArgs...)
	ack := r.description.Confirmation
	args = append(args,
		strconv.FormatInt(ack.FinishedAt, 10),
		strconv.FormatInt(ack.ExpireAt, 10),
		ack.CompletionID,
		r.description.FinalizationIntentDigest,
		strconv.FormatInt(b.config.CompletionMaxLen, 10),
		rootState,
		r.description.ResultCode,
		strconv.FormatInt(bucket.description.RedisNow, 10),
		strconv.FormatInt(proofWindow, 10),
		"FANOUT_CREATING",
	)
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 普通根仍独立复验原token、定义fence和槽责任；根终态在槽释放及有界交接之前发布，桶观察不能跳过这道门禁。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, finishFanoutRootCancelScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutRootCancelUnknown
	} else {
		var description *FanoutRootCancelResultDescription
		description, err = parseFanoutRootCancelDescription(raw, fanoutRootCancelReplyExpectation{
			state:            r.description.RootState,
			resultCode:       r.description.ResultCode,
			runID:            r.description.RootRunID,
			bucketFinishedAt: ack.FinishedAt,
		}, b.config, bucket.description.RedisNow, proofWindow)
		if description != nil {
			result = &FanoutAbsentCreationCancelRootResult{description: description}
		}
		if err == nil && result != nil {
			result.confirmed = &fanoutAbsentCreationCancelRootConfirmation{
				request:   r,
				beginning: b,
				intent:    intent,
			}
		}
	}
	completed = true
	return result, err
}
