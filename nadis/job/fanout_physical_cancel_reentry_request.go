package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

var ErrFanoutPhysicalCancelReentryRequest = errors.New("nadis/job: physical cancellation reentry declaration rejected")

type FanoutPhysicalCancelReentryRequestDescription struct {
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
	PreviousConfirmation        FanoutPhysicalCancelCleanupBatchResultDescription
	Beginning                   FanoutBeginRequestDescription
	Keys                        [2]string
	IntentDigest                string
}

type FanoutPhysicalCancelReentryRequest struct {
	state *fanoutPhysicalCancelReentryRequestState
}

type fanoutPhysicalCancelReentryRequestState struct {
	beginning   *fanoutBeginRequestState
	completed   *fanoutPhysicalCleanupBatchConfirmation
	description FanoutPhysicalCancelReentryRequestDescription
}

// NewFanoutPhysicalCancelReentryRequest 业务作用：冻结真实全物理回收最终确认与同身份更高token的新准备，保留等待或创建两类原始责任及完整已知控制见证。
// 参数说明：
// - beginning：同私有来源和完整配置下由真实新Prepare形成的Begin，新目标合同可独立变化。
// - completed：同私有计划最后一批完整OK或ADOPTED确认，不接受部分、拒绝、未知或其它取消来源。
// 返回：纯内存显式重入材料；来源、配置、最终范围、完整确认、身份或token不同拒绝。不读取时钟、占Source、访问Redis、替换根、重设窗口或清除旧Unknown，当前不提供持久执行入口。
func (p *RuntimeProfile) NewFanoutPhysicalCancelReentryRequest(beginning *FanoutBeginRequest, completed *FanoutPhysicalCancelCleanupBatchResult) (*FanoutPhysicalCancelReentryRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if beginning == nil || beginning.state == nil || completed == nil || completed.description == nil || completed.confirmed == nil {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	b, known, ack := beginning.state, completed.confirmed, *completed.description
	plan := known.plan
	if plan == nil || plan.cleanup == nil || plan.cleanup.reconciled == nil || plan.proof == nil || plan.proof.batch == nil ||
		b.prepared == nil || b.prepared.declaration == nil {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	c, previous := plan.cleanup.reconciled, plan.cleanup.description
	// 共同终态投影不能转换取消来源，原计划与新准备必须同时保留当前私有来源和全部配置。
	if c.keyspace != s.layout.keyspace || c.config != s.description.Config || c.physical == nil || c.creating != nil || c.absent != nil ||
		plan.proof.batch.keyspace != s.layout.keyspace || plan.proof.batch.config != s.description.Config ||
		b.prepared.declaration.keyspace != s.layout.keyspace || b.config != s.description.Config ||
		b.prepared.config != s.description.Config || b.prepared.declaration.config != s.description.Config ||
		(previous.RootOrigin != StateWaitingChildren && previous.RootOrigin != StateFanoutCreating) {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	batch := known.batch
	// 只有真实完整末批可以结清原范围；前缀确认、裸cursor或另一计划不能授予整根替换材料。
	if (ack.Code != FanoutCancelCleanupOK && ack.Code != FanoutCancelCleanupAdopted) || ack.RefusalCode != 0 || !ack.Completed ||
		previous.ShardTotal < 1 || previous.BatchSize < 1 || previous.BatchCount < 1 ||
		ack.PlanIntentDigest != plan.intent || batch.PlanIntentDigest != plan.intent || batch.CleanupIntentDigest != previous.IntentDigest ||
		ack.BatchIntentDigest != batch.IntentDigest || ack.Index != previous.BatchCount-1 || batch.Index != ack.Index ||
		ack.Start != batch.Start || ack.Start != ack.Index*previous.BatchSize || ack.Count != batch.Count ||
		ack.Count != previous.ShardTotal-ack.Start || ack.Count < 1 || ack.Count > previous.BatchSize ||
		ack.NextCursor != previous.ShardTotal || ack.ShardTotal != previous.ShardTotal ||
		ack.ExpireAt != previous.Confirmation.ExpireAt || ack.StartedAt < previous.Confirmation.RedisNow || ack.StartedAt < ack.ExpireAt ||
		ack.BatchCompletedAt < ack.StartedAt || ack.RedisNow < ack.BatchCompletedAt || ack.RedisNow > MaxPersistentInteger ||
		len(known.rootDigest) != 40 || strings.Trim(known.rootDigest, "0123456789abcdef") != "" || len(known.rootFields) != 44 {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	old := fanoutCancelCleanupBeginning(c)
	if old == nil || old.prepared == nil || old.prepared.declaration == nil || old.config != s.description.Config ||
		old.prepared.config != s.description.Config || old.prepared.declaration.keyspace != s.layout.keyspace {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	v := b.description
	oldToken, nextToken := old.prepared.description.AttemptToken, b.prepared.description.AttemptToken
	// 同FID只允许真实更高token的新代次；目标Worker、schema、快照和失败策略属于新代合同，不受旧目标约束。
	if oldToken <= 0 || oldToken > MaxPersistentInteger || nextToken <= oldToken || nextToken > MaxPersistentInteger ||
		v.Qualifier != previous.Qualifier || v.Namespace != previous.Namespace || v.Bucket != previous.FanoutBucket ||
		v.RootScheduleShard != previous.RootScheduleShard || v.FanoutID != previous.FanoutID ||
		v.RootRunID != previous.RootRunID || v.RootJobName != previous.RootJobName || v.RootAttempt != previous.RootAttempt ||
		v.Keys != [2]string{previous.Keys[0], previous.Keys[1]} {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	oldPlan, err := (&FanoutPhysicalCancelCleanupPlan{state: plan}).Description()
	if err != nil {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	fields := make([][2]string, len(known.rootFields))
	var used int64
	last := ""
	for index, field := range known.rootFields {
		if field.name <= last || field.length < 0 || field.length > int64(MaxFanoutCancelFinalizationBytes)-used {
			return nil, ErrFanoutPhysicalCancelReentryRequest
		}
		fields[index] = [2]string{field.name, strconv.FormatInt(field.length, 10)}
		used += field.length
		last = field.name
	}
	description := FanoutPhysicalCancelReentryRequestDescription{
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
		Previous   FanoutPhysicalCancelCleanupPlanDescription
		RootDigest string
		RootFields [][2]string
		Request    FanoutPhysicalCancelReentryRequestDescription
	}{
		Config:     s.description.Config,
		Previous:   oldPlan,
		RootDigest: known.rootDigest,
		RootFields: fields,
		Request:    description,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutPhysicalCancelReentryRequest
	}
	digest := framedJobDigest("fanout_physical_cancel_reentry_request", s.layout.description.Fingerprint, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutPhysicalCancelReentryRequest{state: &fanoutPhysicalCancelReentryRequestState{
		beginning:   b,
		completed:   known,
		description: description,
	}}, nil
}

// Description 业务作用：交付原末批确认与新代次合同的独立标量和数组副本，不从公开材料恢复私有重入权威。
// 参数说明: 无。
// 返回：完整副本或空句柄错误；两个Keys只是创建坐标，不是当前替换授权或完整传输包。
func (r *FanoutPhysicalCancelReentryRequest) Description() (FanoutPhysicalCancelReentryRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutPhysicalCancelReentryRequestDescription{}, ErrFanoutPhysicalCancelReentryRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保留原完整回收、新旧token和新目标合同的私有性。
// 参数说明: 无。
// 返回：固定重入请求类别。
func (r FanoutPhysicalCancelReentryRequest) String() string {
	return "job.FanoutPhysicalCancelReentryRequest"
}

// GoString 业务作用：详细格式化不展开原根控制见证或两代合同。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutPhysicalCancelReentryRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录成员路由、根身份或控制令牌。
// 参数说明: 无。
// 返回：固定字符串属性，不替换根或清除旧未知。
func (r FanoutPhysicalCancelReentryRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
