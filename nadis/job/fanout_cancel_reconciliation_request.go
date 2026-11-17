package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
)

var ErrFanoutCancelReconciliationRequest = errors.New("nadis/job: fanout cancellation reconciliation declaration rejected")

type FanoutCancelReconciliationRequestDescription struct {
	Qualifier                string
	Namespace                string
	FanoutBucket             uint32
	RootScheduleShard        uint32
	FanoutID                 string
	RootRunID                string
	RootJobName              string
	RootAttempt              int32
	RootOrigin               State
	FinalizationKind         string
	RootConfirmation         FanoutRootCancelResultDescription
	RootIntentDigest         string
	FinalizationIntentDigest string
	FinalizationFinishedAt   int64
	FinalizationExpireAt     int64
	FinalizationCompletionID string
	FinalizationRedisNow     int64
	Keys                     [2]string
	Arguments                [1]string
	IntentDigest             string
}

type FanoutCancelReconciliationRequest struct {
	state *fanoutCancelReconciliationRequestState
}

type fanoutCancelReconciliationRequestState struct {
	keyspace    *keyspaceState
	config      RuntimeConfig
	physical    *fanoutRootCancelConfirmation
	creating    *fanoutCreatingCancelRootConfirmation
	absent      *fanoutAbsentCreationCancelRootConfirmation
	description FanoutCancelReconciliationRequestDescription
}

// NewFanoutCancelReconciliationRequest 业务作用：从全物理取消的真实普通根收尾确认冻结对账材料，保留原等待或创建责任链。
// 参数说明：
// - completed：同私有来源及完整运行参数的真实普通根OK或ADOPTED结果，不能由公开值重建。
// 返回：纯内存对账请求；缺少私有完成确认、来源或参数不同则拒绝。不访问Redis、读取时钟、标记对账、回收证据或清除旧未知。
func (p *RuntimeProfile) NewFanoutCancelReconciliationRequest(completed *FanoutRootCancelResult) (*FanoutCancelReconciliationRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if completed == nil || completed.description == nil || completed.confirmed == nil || completed.confirmed.request == nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	c := completed.confirmed
	if (c.waiting == nil) == (c.creating == nil) {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	b, origin := c.creating, StateFanoutCreating
	if c.waiting != nil {
		b, origin = c.waiting.committed.begun, StateWaitingChildren
	}
	r := c.request
	final := r.description.Confirmation
	state := &fanoutCancelReconciliationRequestState{
		keyspace: r.finalized.proof.batch.keyspace,
		config:   r.finalized.proof.batch.config,
		physical: c,
		description: FanoutCancelReconciliationRequestDescription{
			RootOrigin:               origin,
			RootIntentDigest:         c.intent,
			FinalizationIntentDigest: r.description.FinalizationIntentDigest,
			FinalizationFinishedAt:   final.FinishedAt,
			FinalizationExpireAt:     final.ExpireAt,
			FinalizationCompletionID: final.CompletionID,
			FinalizationRedisNow:     final.RedisNow,
		},
	}
	return p.state.newFanoutCancelReconciliationRequest(state, b, *completed.description)
}

// NewFanoutCreatingCancelReconciliationRequest 业务作用：从原Add计划下独立创建取消的真实普通根收尾冻结对账材料，不转为全物理证明。
// 参数说明：
// - completed：同私有来源及完整参数的独立创建取消普通根OK或ADOPTED结果。
// 返回：保留原计划、物理与缺席账及普通根确认的纯内存请求；输入或配置不成立拒绝，不标记对账、清理桶或清除旧未知。
func (p *RuntimeProfile) NewFanoutCreatingCancelReconciliationRequest(completed *FanoutCreatingCancelRootResult) (*FanoutCancelReconciliationRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if completed == nil || completed.description == nil || completed.confirmed == nil || completed.confirmed.request == nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	c := completed.confirmed
	r := c.request
	final := r.description.Confirmation
	state := &fanoutCancelReconciliationRequestState{
		keyspace: r.finalized.proof.publication.batch.keyspace,
		config:   r.finalized.proof.publication.batch.config,
		creating: c,
		description: FanoutCancelReconciliationRequestDescription{
			RootOrigin:               StateFanoutCreating,
			FinalizationKind:         "CREATING",
			RootIntentDigest:         c.intent,
			FinalizationIntentDigest: r.description.FinalizationIntentDigest,
			FinalizationFinishedAt:   final.FinishedAt,
			FinalizationExpireAt:     final.ExpireAt,
			FinalizationCompletionID: final.CompletionID,
			FinalizationRedisNow:     final.RedisNow,
		},
	}
	return p.state.newFanoutCancelReconciliationRequest(state, c.beginning, *completed.description)
}

// NewFanoutAbsentCreationCancelReconciliationRequest 业务作用：从整桶缺席取消的真实普通根收尾冻结对账材料，保持独立屏障和原准备证据。
// 参数说明：
// - completed：同私有来源及完整参数的整桶缺席取消普通根OK或ADOPTED结果。
// 返回：保留原缺席屏障、最终确认及普通根责任的纯内存请求；输入或配置不成立拒绝，不生成物理证明、标记对账、开放回收或清除旧未知。
func (p *RuntimeProfile) NewFanoutAbsentCreationCancelReconciliationRequest(completed *FanoutAbsentCreationCancelRootResult) (*FanoutCancelReconciliationRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if completed == nil || completed.description == nil || completed.confirmed == nil || completed.confirmed.request == nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	c := completed.confirmed
	r := c.request
	final := r.description.Confirmation
	state := &fanoutCancelReconciliationRequestState{
		keyspace: r.finalized.barrier.beginning.prepared.declaration.keyspace,
		config:   r.finalized.config,
		absent:   c,
		description: FanoutCancelReconciliationRequestDescription{
			RootOrigin:               StateFanoutCreating,
			FinalizationKind:         "ABSENT_CREATION",
			RootIntentDigest:         c.intent,
			FinalizationIntentDigest: r.description.FinalizationIntentDigest,
			FinalizationFinishedAt:   final.FinishedAt,
			FinalizationExpireAt:     final.ExpireAt,
			FinalizationCompletionID: final.CompletionID,
			FinalizationRedisNow:     final.RedisNow,
		},
	}
	return p.state.newFanoutCancelReconciliationRequest(state, c.beginning, *completed.description)
}

// newFanoutCancelReconciliationRequest 业务作用：统一冻结三类真实完成链的共同坐标与完整已知历史，不将共同描述转换为另一类私有证明。
// 参数说明：
// - r：只包含一种原私有完成链及其真实最终历史的候选请求。
// - b：原普通根准备和创建合同，不从公开身份重新构造。
// - ack：已完整解释的原普通根OK或ADOPTED确认，包含有界串行交接结果。
// 返回：来源、完整配置和历史时序一致的固定请求；否则整体拒绝。构造不重新计时或确认当前持久后置。
func (s *runtimeProfileState) newFanoutCancelReconciliationRequest(r *fanoutCancelReconciliationRequestState, b *fanoutBeginRequestState, ack FanoutRootCancelResultDescription) (*FanoutCancelReconciliationRequest, error) {
	if b == nil || r.keyspace != s.layout.keyspace || r.config != s.description.Config ||
		b.config != s.description.Config || b.prepared.config != s.description.Config ||
		b.prepared.declaration.config != s.description.Config || b.prepared.declaration.keyspace != s.layout.keyspace ||
		(ack.Code != FanoutRootCancelOK && ack.Code != FanoutRootCancelAdopted) || ack.BucketRefusalCode != 0 {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	v := r.description
	// 桶与普通根分属不同槽，原完成确认允许配置内的时钟漂移；保留两端原时刻，不能靠构造消除当前复验。
	if ack.FinishedAt <= 0 || ack.ExpireAt <= ack.FinishedAt ||
		ack.RedisNow < ack.FinishedAt || ack.RedisNow > MaxPersistentInteger ||
		v.FinalizationFinishedAt <= 0 || v.FinalizationExpireAt <= v.FinalizationFinishedAt ||
		v.FinalizationRedisNow < v.FinalizationFinishedAt ||
		v.FinalizationFinishedAt > ack.FinishedAt && v.FinalizationFinishedAt-ack.FinishedAt > r.config.ClockDriftAllowanceMillis ||
		v.FinalizationRedisNow > ack.RedisNow && v.FinalizationRedisNow-ack.RedisNow > r.config.ClockDriftAllowanceMillis ||
		(ack.State != StateCancelled && ack.State != StateFailed) {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	original := b.description
	k := &Keyspace{state: r.keyspace}
	root, err := k.FanoutRoot(original.FanoutID)
	if err != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	indexes, err := k.Fanout(original.Bucket)
	if err != nil {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	v.Qualifier, v.Namespace = original.Qualifier, original.Namespace
	v.FanoutBucket, v.RootScheduleShard = original.Bucket, original.RootScheduleShard
	v.FanoutID, v.RootRunID, v.RootJobName = original.FanoutID, original.RootRunID, original.RootJobName
	v.RootAttempt, v.RootConfirmation = original.RootAttempt, ack
	v.Keys = [2]string{root, indexes.Roots}
	v.Arguments = [1]string{original.FanoutID}
	material, err := json.Marshal(struct {
		Config    RuntimeConfig
		Beginning FanoutBeginRequestDescription
		Request   FanoutCancelReconciliationRequestDescription
	}{
		Config:    r.config,
		Beginning: original,
		Request:   v,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutCancelReconciliationRequest
	}
	// 原普通根动作意图已绑定其完整最终请求、Begin或Waiting及交接政策；共同请求继续绑定这份历史，不丢弃原私有链。
	digest := framedJobDigest("fanout_cancel_reconciliation_request", s.layout.description.Fingerprint, string(material))
	v.IntentDigest = hex.EncodeToString(digest[:])
	r.description = v
	return &FanoutCancelReconciliationRequest{state: r}, nil
}

// Description 业务作用：显式交付共同对账坐标、原最终历史和完整普通根确认，保持三类原责任来源私有。
// 参数说明: 无。
// 返回：独立标量及数组副本；空句柄拒绝。FinalizationKind空文本表示全物理取消，其它值沿原CREATING或ABSENT_CREATION；描述不授予当前对账或回收权。
func (r *FanoutCancelReconciliationRequest) Description() (FanoutCancelReconciliationRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCancelReconciliationRequestDescription{}, ErrFanoutCancelReconciliationRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持普通根、桶身份、完成事件和原动作意图私有。
// 参数说明: 无。
// 返回：固定对账请求类别，不展开历史材料。
func (r FanoutCancelReconciliationRequest) String() string {
	return "job.FanoutCancelReconciliationRequest"
}

// GoString 业务作用：详细格式化仍不输出对账控制坐标或完成历史。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutCancelReconciliationRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录原根、桶、完成时刻或动作摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不取得对账、清理或清除未知的权威。
func (r FanoutCancelReconciliationRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
