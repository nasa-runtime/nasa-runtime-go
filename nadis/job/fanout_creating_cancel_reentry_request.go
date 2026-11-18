package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

var ErrFanoutCreatingCancelReentryRequest = errors.New("nadis/job: original creating cancellation reentry declaration rejected")

type FanoutCreatingCancelReentryRequestDescription struct {
	Qualifier                   string
	Namespace                   string
	FanoutBucket                uint32
	RootScheduleShard           uint32
	FanoutID                    string
	RootRunID                   string
	RootJobName                 string
	RootAttempt                 int32
	RootOrigin                  State
	PreviousAttemptToken        int64
	NextAttemptToken            int64
	PreviousCleanupIntentDigest string
	PreviousConfirmation        FanoutCreatingCancelCleanupBatchResultDescription
	Beginning                   FanoutBeginRequestDescription
	Keys                        [2]string
	IntentDigest                string
}

type FanoutCreatingCancelReentryRequest struct {
	state *fanoutCreatingCancelReentryRequestState
}

type fanoutCreatingCancelReentryRequestState struct {
	beginning   *fanoutBeginRequestState
	completed   *fanoutCreatingCleanupBatchConfirmation
	description FanoutCreatingCancelReentryRequestDescription
}

// NewFanoutCreatingCancelReentryRequest 业务作用：冻结原Add计划创建取消的真实完整回收确认与同身份更高token的新准备，保留物理与独立缺席责任及完整已知控制见证。
// 参数说明：
// - beginning：同私有来源和完整配置下由真实新Prepare形成的Begin，新目标合同可独立变化。
// - completed：同私有计划最后一批完整OK或ADOPTED确认，不接受部分、拒绝、未知或其它取消来源。
// 返回：纯内存显式重入材料；来源、配置、最终范围、完整确认、身份或token不同拒绝。不读取时钟、占Source、访问Redis、替换根、重设窗口或清除旧Unknown；持久执行须通过BeginFanoutAfterCreatingCancelCleanup重新复验当前普通根与完整旧栅栏。
func (p *RuntimeProfile) NewFanoutCreatingCancelReentryRequest(beginning *FanoutBeginRequest, completed *FanoutCreatingCancelCleanupBatchResult) (*FanoutCreatingCancelReentryRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if beginning == nil || beginning.state == nil || completed == nil || completed.description == nil || completed.confirmed == nil {
		return nil, ErrFanoutCreatingCancelReentryRequest
	}
	b, known, ack := beginning.state, completed.confirmed, *completed.description
	plan := known.plan
	if plan == nil || plan.cleanup == nil || plan.cleanup.reconciled == nil || plan.proof == nil || plan.proof.publication == nil || plan.proof.publication.batch == nil ||
		b.prepared == nil || b.prepared.declaration == nil {
		return nil, ErrFanoutCreatingCancelReentryRequest
	}
	c, previous := plan.cleanup.reconciled, plan.cleanup.description
	// 共同终态投影不能转换取消来源，原计划与新准备必须同时保留当前私有来源和全部配置。
	if c.keyspace != s.layout.keyspace || c.config != s.description.Config || c.creating == nil || c.physical != nil || c.absent != nil ||
		plan.proof.publication.batch.keyspace != s.layout.keyspace || plan.proof.publication.batch.config != s.description.Config ||
		b.prepared.declaration.keyspace != s.layout.keyspace || b.config != s.description.Config ||
		b.prepared.config != s.description.Config || b.prepared.declaration.config != s.description.Config ||
		(previous.RootOrigin != StateFanoutCreating || previous.FinalizationKind != "CREATING") {
		return nil, ErrFanoutCreatingCancelReentryRequest
	}
	batch := known.batch
	// 只有真实完整末批可以结清原范围；前缀确认、裸cursor或另一计划不能授予整根替换材料。
	if (ack.Code != FanoutCancelCleanupOK && ack.Code != FanoutCancelCleanupAdopted) || ack.RefusalCode != 0 || !ack.Completed ||
		previous.ShardTotal < 1 || previous.BatchSize < 1 || previous.BatchCount < 1 ||
		ack.PlanIntentDigest != plan.intent || batch.PlanIntentDigest != plan.intent || batch.CleanupIntentDigest != previous.IntentDigest ||
		ack.BatchIntentDigest != batch.IntentDigest || ack.Index != previous.BatchCount-1 || batch.Index != ack.Index ||
		ack.Start != batch.Start || ack.Start != ack.Index*previous.BatchSize || ack.Count != batch.Count ||
		ack.Count != previous.ShardTotal-ack.Start || ack.Count < 1 || ack.Count > previous.BatchSize ||
		ack.PhysicalCount != batch.PhysicalCount || ack.AbsentCount != batch.AbsentCount ||
		ack.PhysicalCount < 0 || ack.AbsentCount < 0 || int64(ack.PhysicalCount)+int64(ack.AbsentCount) != int64(ack.Count) ||
		len(known.ownership) != 0 || known.ownershipDigest != "" ||
		ack.NextCursor != previous.ShardTotal || ack.ShardTotal != previous.ShardTotal ||
		ack.ExpireAt != previous.Confirmation.ExpireAt || ack.StartedAt < previous.Confirmation.RedisNow || ack.StartedAt < ack.ExpireAt ||
		ack.BatchCompletedAt < ack.StartedAt || ack.RedisNow < ack.BatchCompletedAt || ack.RedisNow > MaxPersistentInteger ||
		len(known.rootDigest) != 40 || strings.Trim(known.rootDigest, "0123456789abcdef") != "" || len(known.rootFields) != 49 {
		return nil, ErrFanoutCreatingCancelReentryRequest
	}
	old := fanoutCancelCleanupBeginning(c)
	if old == nil || old.prepared == nil || old.prepared.declaration == nil || old.config != s.description.Config ||
		old.prepared.config != s.description.Config || old.prepared.declaration.keyspace != s.layout.keyspace {
		return nil, ErrFanoutCreatingCancelReentryRequest
	}
	v := b.description
	oldToken, nextToken := old.prepared.description.AttemptToken, b.prepared.description.AttemptToken
	// 同FID只允许真实更高token的新代次；目标Worker、schema、快照和失败策略属于新代合同，不受旧目标约束。
	if oldToken <= 0 || oldToken > MaxPersistentInteger || nextToken <= oldToken || nextToken > MaxPersistentInteger ||
		v.Qualifier != previous.Qualifier || v.Namespace != previous.Namespace || v.Bucket != previous.FanoutBucket ||
		v.RootScheduleShard != previous.RootScheduleShard || v.FanoutID != previous.FanoutID ||
		v.RootRunID != previous.RootRunID || v.RootJobName != previous.RootJobName || v.RootAttempt != previous.RootAttempt ||
		v.Keys != [2]string{previous.Keys[0], previous.Keys[1]} {
		return nil, ErrFanoutCreatingCancelReentryRequest
	}
	oldPlan, err := (&FanoutCreatingCancelCleanupPlan{state: plan}).Description()
	if err != nil {
		return nil, ErrFanoutCreatingCancelReentryRequest
	}
	fields := make([][2]string, len(known.rootFields))
	var used int64
	last := ""
	for index, field := range known.rootFields {
		if field.name <= last || field.length < 0 || field.length > int64(MaxFanoutCancelFinalizationBytes)-used {
			return nil, ErrFanoutCreatingCancelReentryRequest
		}
		fields[index] = [2]string{field.name, strconv.FormatInt(field.length, 10)}
		used += field.length
		last = field.name
	}
	description := FanoutCreatingCancelReentryRequestDescription{
		Qualifier:                   v.Qualifier,
		Namespace:                   v.Namespace,
		FanoutBucket:                v.Bucket,
		RootScheduleShard:           v.RootScheduleShard,
		FanoutID:                    v.FanoutID,
		RootRunID:                   v.RootRunID,
		RootJobName:                 v.RootJobName,
		RootAttempt:                 v.RootAttempt,
		RootOrigin:                  previous.RootOrigin,
		PreviousAttemptToken:        oldToken,
		NextAttemptToken:            nextToken,
		PreviousCleanupIntentDigest: plan.intent,
		PreviousConfirmation:        ack,
		Beginning:                   v,
		Keys:                        v.Keys,
	}
	material, err := json.Marshal(struct {
		Config     RuntimeConfig
		Previous   FanoutCreatingCancelCleanupPlanDescription
		RootDigest string
		RootFields [][2]string
		Request    FanoutCreatingCancelReentryRequestDescription
	}{
		Config:     s.description.Config,
		Previous:   oldPlan,
		RootDigest: known.rootDigest,
		RootFields: fields,
		Request:    description,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutCreatingCancelReentryRequest
	}
	digest := framedJobDigest("fanout_creating_cancel_reentry_request", s.layout.description.Fingerprint, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutCreatingCancelReentryRequest{state: &fanoutCreatingCancelReentryRequestState{
		beginning:   b,
		completed:   known,
		description: description,
	}}, nil
}

// Description 业务作用：交付原末批确认与新代次合同的独立标量和数组副本，不从公开材料恢复私有重入权威。
// 参数说明: 无。
// 返回：完整副本或空句柄错误；两个Keys只是创建坐标，不是当前替换授权或完整传输包。
func (r *FanoutCreatingCancelReentryRequest) Description() (FanoutCreatingCancelReentryRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCreatingCancelReentryRequestDescription{}, ErrFanoutCreatingCancelReentryRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保留原完整创建回收、新旧token和新目标合同的私有性。
// 参数说明: 无。
// 返回：固定重入请求类别。
func (r FanoutCreatingCancelReentryRequest) String() string {
	return "job.FanoutCreatingCancelReentryRequest"
}

// GoString 业务作用：详细格式化不展开原根控制见证或两代合同。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutCreatingCancelReentryRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录成员路由、根身份或控制令牌。
// 参数说明: 无。
// 返回：固定字符串属性，不替换根或清除旧未知。
func (r FanoutCreatingCancelReentryRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
