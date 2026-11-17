package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

var (
	ErrFanoutRootCancelRejected     = errors.New("nadis/job: fanout ordinary root cancellation refused")
	ErrFanoutRootCancelVerification = errors.New("nadis/job: final fanout cancellation verification unavailable")
	ErrFanoutRootCancelUnknown      = errors.New("nadis/job: fanout ordinary root cancellation outcome unknown")
)

//go:embed lua/verify_fanout_root_cancel.lua
var verifyFanoutRootCancelTemplate string

var verifyFanoutRootCancelScript = strings.Replace(verifyFanoutRootCancelTemplate, "-- CANCEL_FINALIZATION_READER", finalizeFanoutCancelScript, 1)

//go:embed lua/finish_fanout_root_cancel.lua
var finishFanoutRootCancelScript string

// FinishFanoutRootCancel 业务作用：以原普通根等待权威和当前完整取消桶终态收尾普通根，持久终态先于串行槽释放。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总预算，覆盖所有实际读写、解释、defer及最终日志。
// - request：本profile原私有完整最终确认冻结的普通根取消完成请求。
// - waiting：同私有来源、完整配置及同一根的原等待请求，保留原普通合同、token与固定等待证据。
// 返回：完整普通根完成及最多100个队首交接，或同原意图严格采用；当前只收尾完整WAITING_CHILDREN。桶复验失败不发送普通根；普通根已发后的异常整体Unknown并先保护Node，不补部分发布或清旧未知，不标记对账或证明真实业务已经退出。
func (p *RuntimeProfile) FinishFanoutRootCancel(ctx context.Context, request *FanoutRootCancelRequest, waiting *FanoutRootWaitingRequest) (result *FanoutRootCancelResult, err error) {
	return p.finishFanoutRootCancel(ctx, request, waiting, nil)
}

// finishFanoutRootCancel 业务作用：按已冻结的等待或创建权威共享两阶段取消收尾，保护、真实资源责任及完整交接不能因入口不同而分离。
// 参数说明：
// - ctx：覆盖桶复验、普通根操作及真实日志退出的原总预算。
// - request：同私有来源的完整最终桶确认及显式普通根结果政策。
// - waiting：等待态原权威，与beginning恰有一项非空。
// - beginning：创建态原Begin请求，传递真实Prepare确认、普通声明与完整创建选择。
// 返回：完整终态及有界交接确认或确定拒绝；桶读取失败不发送父根，父根已发后的异常整体Unknown且先保护Node，不补半发布或清除旧未决。
func (p *RuntimeProfile) finishFanoutRootCancel(ctx context.Context, request *FanoutRootCancelRequest, waiting *FanoutRootWaitingRequest, beginning *FanoutBeginRequest) (result *FanoutRootCancelResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || (waiting == nil) == (beginning == nil) {
		return nil, ErrFanoutRootCancelRequest
	}
	r := request.state
	var w *fanoutRootWaitingRequestState
	var b *fanoutBeginRequestState
	origin := "FANOUT_CREATING"
	if waiting != nil {
		if waiting.state == nil {
			return nil, ErrFanoutRootCancelRequest
		}
		w, origin = waiting.state, "WAITING_CHILDREN"
		b = w.committed.begun
	} else {
		if beginning.state == nil {
			return nil, ErrFanoutRootCancelRequest
		}
		b = beginning.state
	}
	root, begun := r.finalized.proof.batch.description.Root, b.description
	// 原声明和准备确认保留普通根控制令牌，不能以桶目标Worker、公开描述或另一根材料取得回填权威。
	if r.finalized.proof.batch.keyspace != s.layout.keyspace ||
		r.finalized.proof.batch.config != s.description.Config ||
		b.prepared.declaration.keyspace != s.layout.keyspace ||
		b.config != s.description.Config || b.prepared.config != s.description.Config ||
		b.prepared.declaration.config != s.description.Config ||
		r.description.FanoutID != begun.FanoutID ||
		r.description.RootRunID != begun.RootRunID ||
		r.description.RootAttempt != begun.RootAttempt ||
		r.description.RootJobName != begun.RootJobName ||
		r.description.RootScheduleShard != begun.RootScheduleShard ||
		r.description.FanoutBucket != begun.Bucket ||
		r.finalized.proof.batch.description.SnapshotID != begun.SnapshotID ||
		root.ShardTotal != begun.ShardTotal {
		return nil, ErrFanoutRootCancelRequest
	}
	if w != nil && (w.committed.config != s.description.Config ||
		r.description.Keys != w.description.Keys ||
		r.description.FanoutID != w.description.FanoutID ||
		r.description.RootRunID != w.description.RootRunID ||
		r.description.RootAttempt != w.description.RootAttempt ||
		r.finalized.proof.batch.description.SnapshotID != w.description.SnapshotID ||
		root.ShardTotal != w.committed.request.ShardTotal) {
		return nil, ErrFanoutRootCancelRequest
	}
	// 同一根身份仍须保持原创建合同，不能把变更后的策略或目标合同与旧普通等待权威拼接。
	if root.Qualifier != begun.Qualifier || root.Namespace != begun.Namespace ||
		root.Bucket != begun.Bucket || root.RootScheduleShard != begun.RootScheduleShard ||
		root.RootJobName != begun.RootJobName || root.WorkerName != begun.WorkerName ||
		root.ContractRevision != begun.ContractRevision || root.SchemaID != begun.SchemaID ||
		root.WireCodec != begun.WireCodec || root.ReceiptTimeoutMillis != begun.ReceiptTimeoutMillis ||
		root.ReceiptMaxRetries != begun.ReceiptMaxRetries || root.FailurePolicy != begun.FailurePolicy ||
		root.CreateDeadlineAt != begun.PreparedDeadlineAt {
		return nil, ErrFanoutRootCancelRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutRootCancel(nil, err, false)
		return nil, err
	}
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutRootCancel(nil, err, false)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutRootCancel(nil, err, false)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutRootCancel(nil, ErrSourceBusy, false)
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
			// 普通根可能已终态或释放槽，未知必须先关闭共同准入并保留独立责任，日志或元数据注销不能清账。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutRootCancel(result, err, sent)
	}()
	s.recoverFanoutRootCancelCapacity()
	proofKeys, proofArgs, planErr := s.fanoutCancelFinalizationPlan(r.finalized)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutRootCancelRequest
	}
	var keys []string
	var controlArgs []any
	if w != nil {
		_, _, keys, controlArgs, planErr = s.fanoutRootWaitingPlan(w)
	} else {
		keys, controlArgs, planErr = s.fanoutCreatingRootCancelPlan(r, b)
	}
	if planErr != nil {
		completed = true
		return nil, ErrFanoutRootCancelRequest
	}
	var waitingView *FanoutRootWaitingRequestDescription
	var creatingView *FanoutBeginRequestDescription
	if w != nil {
		waitingView = &w.description
	} else {
		creatingView = &b.description
	}
	material, planErr := json.Marshal(struct {
		Request      FanoutRootCancelRequestDescription
		Waiting      *FanoutRootWaitingRequestDescription `json:"Waiting,omitempty"`
		Definition   DefinitionDescription
		HandoffLimit int
		Creating     *FanoutBeginRequestDescription `json:"Creating,omitempty"`
	}{
		Request:      r.description,
		Waiting:      waitingView,
		Definition:   b.prepared.declaration.definition.description,
		HandoffLimit: 100,
		Creating:     creatingView,
	})
	if planErr != nil {
		completed = true
		return nil, ErrFanoutRootCancelRequest
	}
	digest := framedJobDigest("finish_fanout_root_cancel", string(material))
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
	// 同次桶终态门禁封闭最终发布首写分支，读失败不会获得普通根发送许可，也不生成新的持久未知。
	raw, readErr := s.layout.source.client.Eval(ctx, verifyFanoutRootCancelScript, proofKeys, proofArgs...).Result()
	if readErr != nil || layoutCallContext(ctx) != nil {
		completed = true
		if ctx.Err() != nil {
			return nil, ErrLayoutContext
		}
		return nil, ErrFanoutRootCancelVerification
	}
	bucket, proofErr := parseFanoutCancelFinalizationReply(raw, r.finalized.proof.batch.description, r.finalized.proof.batch.config)
	if proofErr == ErrFanoutCancelFinalizationRejected && bucket != nil {
		completed = true
		return &FanoutRootCancelResult{description: &FanoutRootCancelResultDescription{
			Code:              FanoutRootCancelBucketRejected,
			BucketRefusalCode: bucket.description.Code,
		}}, ErrFanoutRootCancelRejected
	}
	if proofErr != nil || bucket == nil || bucket.description.Code != FanoutCancelFinalizationAdopted {
		completed = true
		return nil, ErrFanoutRootCancelVerification
	}
	rootState, stateErr := r.description.RootState.WireName()
	if stateErr != nil {
		completed = true
		return nil, ErrFanoutRootCancelRequest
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
		origin,
	)
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 当前普通根同槽复验仍是独立门禁，桶完成观察不能替代原token、等待索引、删除取消或串行槽责任。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, finishFanoutRootCancelScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutRootCancelUnknown
	} else {
		result, err = parseFanoutRootCancelReply(raw, r.description, b.config, bucket.description.RedisNow, proofWindow)
		if err == nil {
			result.confirmed = &fanoutRootCancelConfirmation{
				request: r,
				waiting: w,
				intent:  intent,
			}
			if w == nil {
				result.confirmed.creating = b
			}
		}
	}
	completed = true
	return result, err
}

// parseFanoutRootCancelReply 业务作用：整体核对原普通根结果、固定完成时刻及保留期和事件，裸终态不能代替完整动作确认。
// 参数说明：
// - raw：单次普通根脚本的完整响应，不调用任意对象格式化方法。
// - request：原冻结的普通状态、结果政策及业务参数。
// - config：原完整参数，限定Run保留期限及跨槽时钟容差。
// - bucketNow：发送普通根前实际桶复验时刻，不重新取得等待窗口。
// - proofWindow：桶复验开始时原上下文的剩余毫秒预算，限定两阶段耗时且不延长原调用。
// 返回：完整完成或严格采用，非空队列还须整体解释处理/删除计数、唯一开放身份与持久委托；确定拒绝仅Code，畸形、精度、期限、交接或时钟矛盾整体Unknown，无前缀结果。
func parseFanoutRootCancelReply(raw any, request FanoutRootCancelRequestDescription, config RuntimeConfig, bucketNow, proofWindow int64) (*FanoutRootCancelResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 12 {
		return nil, ErrFanoutRootCancelUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutRootCancelUnknown
	}
	code, err := ParseFanoutRootCancelCode(name)
	if err != nil || code == FanoutRootCancelBucketRejected {
		return nil, ErrFanoutRootCancelUnknown
	}
	if code != FanoutRootCancelOK && code != FanoutRootCancelAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutRootCancelUnknown
		}
		return &FanoutRootCancelResult{description: &FanoutRootCancelResultDescription{Code: code}}, ErrFanoutRootCancelRejected
	}
	if len(fields) != 8 && len(fields) != 12 {
		return nil, ErrFanoutRootCancelUnknown
	}
	state, _ := request.RootState.WireName()
	if fields[1] != state || fields[7] != request.ResultCode {
		return nil, ErrFanoutRootCancelUnknown
	}
	wake := int64(-1)
	var processed, cancelled int64
	opened, delegated := "", false
	if len(fields) == 8 {
		if fields[3] != "-1" {
			return nil, ErrFanoutRootCancelUnknown
		}
	} else {
		for offset, target := range []*int64{&processed, &cancelled} {
			text, valid := fields[8+offset].(string)
			if !valid {
				return nil, ErrFanoutRootCancelUnknown
			}
			value, parseErr := runRecordInteger(text)
			if parseErr != nil {
				return nil, ErrFanoutRootCancelUnknown
			}
			*target = value
		}
		var valid bool
		opened, valid = fields[10].(string)
		if !valid || opened != "" && (!canonicalRunID(opened) || opened == request.RootRunID) || processed < 1 || processed > 100 || cancelled > processed {
			return nil, ErrFanoutRootCancelUnknown
		}
		if fields[11] != "0" && fields[11] != "1" {
			return nil, ErrFanoutRootCancelUnknown
		}
		delegated = fields[11] == "1"
		if opened != "" {
			wake = 0
			if cancelled == processed || delegated {
				return nil, ErrFanoutRootCancelUnknown
			}
		}
		if delegated && (processed != 100 || opened != "") || fields[3] != strconv.FormatInt(wake, 10) {
			return nil, ErrFanoutRootCancelUnknown
		}
	}
	event, ok := fields[5].(string)
	if !ok || !manualFireStreamID(event) {
		return nil, ErrFanoutRootCancelUnknown
	}
	var values [8]int64
	for _, index := range []int{2, 4, 6} {
		text, ok := fields[index].(string)
		if !ok || text == "" {
			return nil, ErrFanoutRootCancelUnknown
		}
		values[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutRootCancelUnknown
		}
	}
	if values[2] <= 0 || values[6] < values[2] ||
		config.RunRetentionMillis > MaxPersistentInteger-values[2] ||
		values[4] != values[2]+config.RunRetentionMillis ||
		bucketNow > values[6] && bucketNow-values[6] > config.ClockDriftAllowanceMillis ||
		values[6] > bucketNow && values[6]-bucketNow > config.ClockDriftAllowanceMillis+proofWindow ||
		request.Confirmation.FinishedAt > values[2] && request.Confirmation.FinishedAt-values[2] > config.ClockDriftAllowanceMillis {
		return nil, ErrFanoutRootCancelUnknown
	}
	return &FanoutRootCancelResult{description: &FanoutRootCancelResultDescription{
		Code:                code,
		State:               request.RootState,
		ResultCode:          request.ResultCode,
		FinishedAt:          values[2],
		ExpireAt:            values[4],
		CompletionID:        event,
		RedisNow:            values[6],
		WakeDelayMillis:     wake,
		ProcessedQueuedRuns: processed,
		CancelledQueuedRuns: cancelled,
		HandedOffRunID:      opened,
		ReapingDelegated:    delegated,
	}}, nil
}
