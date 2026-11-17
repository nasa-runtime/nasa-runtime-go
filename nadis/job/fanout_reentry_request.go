package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
)

var ErrFanoutReentryRequest = errors.New("nadis/job: fanout reentry declaration rejected")

type FanoutReentryRequestDescription struct {
	Qualifier                   string
	Namespace                   string
	FanoutBucket                uint32
	RootScheduleShard           uint32
	FanoutID                    string
	RootRunID                   string
	RootJobName                 string
	RootAttempt                 int32
	PreviousAttemptToken        int64
	NextAttemptToken            int64
	PreviousCleanupIntentDigest string
	PreviousConfirmation        FanoutCancelCleanupResultDescription
	Beginning                   FanoutBeginRequestDescription
	Keys                        [2]string
	IntentDigest                string
}

type FanoutReentryRequest struct {
	state *fanoutReentryRequestState
}

type fanoutReentryRequestState struct {
	beginning   *fanoutBeginRequestState
	cleaned     *fanoutCancelCleanupRequestState
	description FanoutReentryRequestDescription
}

// NewFanoutReentryRequest 业务作用：将同身份已知回收与更高真实token的新准备共同冻结，保留新旧两代各自的合同与责任链。
// 参数说明：
// - beginning：本私有来源和完整配置下由真实新Prepare确认产生的Begin，不能用旧token或公开材料替代。
// - completed：本私有来源真实整桶缺席取消回收的完整OK或ADOPTED确认，不接受拒绝、未知或裸回收态。
// 返回：纯内存显式重入请求；身份、来源、配置、token或完整确认不成立拒绝。构造不读取时钟、访问Redis、占Source、创建批次、延长窗口、清旧未知或证明当前替换门禁成立。
func (p *RuntimeProfile) NewFanoutReentryRequest(beginning *FanoutBeginRequest, completed *FanoutCancelCleanupResult) (*FanoutReentryRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 两端都必须来自真实私有入口，公开描述相同不能授予替换已回收控制根的材料。
	if beginning == nil || beginning.state == nil || completed == nil || completed.confirmed == nil || completed.description == nil {
		return nil, ErrFanoutReentryRequest
	}
	b, c, ack := beginning.state, completed.confirmed, *completed.description
	if c.reconciled == nil || c.reconciled.keyspace != s.layout.keyspace || c.reconciled.config != s.description.Config ||
		c.reconciled.absent == nil || c.reconciled.physical != nil || c.reconciled.creating != nil ||
		b.prepared == nil || b.prepared.declaration == nil || b.prepared.declaration.keyspace != s.layout.keyspace ||
		b.config != s.description.Config || b.prepared.config != s.description.Config || b.prepared.declaration.config != s.description.Config ||
		(ack.Code != FanoutCancelCleanupOK && ack.Code != FanoutCancelCleanupAdopted) || ack.RefusalCode != 0 {
		return nil, ErrFanoutReentryRequest
	}
	old := fanoutCancelCleanupBeginning(c.reconciled)
	if old == nil || old.prepared == nil || old.prepared.declaration == nil ||
		old.config != s.description.Config || old.prepared.config != s.description.Config || old.prepared.declaration.keyspace != s.layout.keyspace {
		return nil, ErrFanoutReentryRequest
	}
	v, previous := b.description, c.description
	oldToken, nextToken := old.prepared.description.AttemptToken, b.prepared.description.AttemptToken
	// 同FID可以在普通Run保留期之后再次出现，只有更高的真实准备token才能区分新旧代次，不能永久禁止合法重用。
	if oldToken <= 0 || oldToken > MaxPersistentInteger || nextToken <= oldToken || nextToken > MaxPersistentInteger ||
		v.Qualifier != previous.Qualifier || v.Namespace != previous.Namespace || v.Bucket != previous.FanoutBucket ||
		v.RootScheduleShard != previous.RootScheduleShard || v.FanoutID != previous.FanoutID ||
		v.RootRunID != previous.RootRunID || v.RootJobName != previous.RootJobName || v.RootAttempt != previous.RootAttempt ||
		v.Keys != [2]string{previous.Keys[0], previous.Keys[1]} {
		return nil, ErrFanoutReentryRequest
	}
	// 历史当前观察可以达到共同最大纪元；保留真实完整确认，不把它转成本地计时或借构造重设原截止。
	if ack.RequestIntentDigest != previous.IntentDigest || ack.ShardTotal != previous.ShardTotal ||
		ack.ExpireAt != previous.Confirmation.ExpireAt || ack.CleanedAt < previous.Confirmation.RedisNow ||
		ack.CleanedAt < ack.ExpireAt || ack.RedisNow < ack.CleanedAt || ack.RedisNow > MaxPersistentInteger {
		return nil, ErrFanoutReentryRequest
	}
	description := FanoutReentryRequestDescription{
		Qualifier:                   v.Qualifier,
		Namespace:                   v.Namespace,
		FanoutBucket:                v.Bucket,
		RootScheduleShard:           v.RootScheduleShard,
		FanoutID:                    v.FanoutID,
		RootRunID:                   v.RootRunID,
		RootJobName:                 v.RootJobName,
		RootAttempt:                 v.RootAttempt,
		PreviousAttemptToken:        oldToken,
		NextAttemptToken:            nextToken,
		PreviousCleanupIntentDigest: previous.IntentDigest,
		PreviousConfirmation:        ack,
		Beginning:                   v,
		Keys:                        v.Keys,
	}
	material, err := json.Marshal(struct {
		Config          RuntimeConfig
		PreviousRequest FanoutCancelCleanupRequestDescription
		Request         FanoutReentryRequestDescription
	}{
		Config:          s.description.Config,
		PreviousRequest: previous,
		Request:         description,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutReentryRequest
	}
	digest := framedJobDigest("fanout_reentry_request", s.layout.description.Fingerprint, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutReentryRequest{state: &fanoutReentryRequestState{
		beginning:   b,
		cleaned:     c,
		description: description,
	}}, nil
}

// Description 业务作用：显式交付新旧代次、完整回收确认与新Begin合同，副本不授予当前替换或执行权。
// 参数说明: 无。
// 返回：独立标量与嵌套数组副本；空句柄拒绝。两个Keys仅为创建坐标，实际执行仍须完整旧栅栏、当前普通证明和原窗口，不是完整传输包。
func (r *FanoutReentryRequest) Description() (FanoutReentryRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutReentryRequestDescription{}, ErrFanoutReentryRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持原回收、根身份、新旧token和新目标合同私有。
// 参数说明: 无。
// 返回：固定重入请求类别。
func (r FanoutReentryRequest) String() string {
	return "job.FanoutReentryRequest"
}

// GoString 业务作用：详细格式化不展开两代控制材料或快照载荷。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutReentryRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录旧完成时刻、原意图或新目标。
// 参数说明: 无。
// 返回：固定字符串属性，不创建批次或清除旧未知。
func (r FanoutReentryRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
