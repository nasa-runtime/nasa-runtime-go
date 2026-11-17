package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"
)

var ErrFanoutAbsentCreationCancelRootRequest = errors.New("nadis/job: absent creation cancellation ordinary root declaration rejected")

type FanoutAbsentCreationCancelRootRequestDescription struct {
	Qualifier                string
	Namespace                string
	RootScheduleShard        uint32
	FanoutBucket             uint32
	RootRunID                string
	FanoutID                 string
	RootAttempt              int32
	RootJobName              string
	FinalizationIntentDigest string
	Confirmation             FanoutAbsentCreationCancelFinalizationResultDescription
	RootState                State
	ResultCode               string
	ErrorType                string
	ResultSummary            string
	IntentDigest             string
	Keys                     [6]string
	Arguments                [11]string
}

type FanoutAbsentCreationCancelRootRequest struct {
	state *fanoutAbsentCreationCancelRootRequestState
}

type fanoutAbsentCreationCancelRootRequestState struct {
	finalized   *fanoutAbsentCreationCancelFinalizationRequestState
	description FanoutAbsentCreationCancelRootRequestDescription
}

// NewFanoutAbsentCreationCancelRootRequest 业务作用：从真实完整的独立整桶缺席取消终态确认冻结普通根收尾材料，保留原完成证据且不将裸终态当作当前回填权威。
// 参数说明：
// - finalized：本profile同私有Keyspace及完整运行参数的真实OK或ADOPTED最终回执，不接受公开描述、JSON或确定拒绝。
// - errorType：显式业务分类，最多4096字节合法UTF-8；仅精确WAIT_TIMEOUT映射普通根FAILED，精确JOB_DELETED选择同名结果码，不从原取消原因推断。
// - summary：最多MaxRunFinishInputBytes的合法UTF-8摘要，按原MaxResultSummaryBytes在字符边界保留。
// 返回：纯内存六键十一参数请求及固定完整意图；来源、配置、回执或输入不成立整体拒绝。构造不读写Redis、不读取时钟、不完成普通根、标记对账、释放串行槽或清除旧未知，执行仍须当前桶与普通根完整复验。
func (p *RuntimeProfile) NewFanoutAbsentCreationCancelRootRequest(finalized *FanoutAbsentCreationCancelFinalizationResult, errorType, summary string) (*FanoutAbsentCreationCancelRootRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 只有真实完整确认保留的私有关联可以形成后续收尾材料，裸状态、公开副本或确定拒绝不能取得这份责任。
	if finalized == nil || finalized.description == nil || finalized.confirmed == nil || (finalized.description.Code != FanoutCancelFinalizationOK && finalized.description.Code != FanoutCancelFinalizationAdopted) {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	r := finalized.confirmed
	// 完整配置同时限定本地预算和持久语义，来源或任一参数变化都必须重新取得适用的确认。
	if r.barrier.beginning.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	// 输入先受独立预算约束，摘要保留上限再小也不能引入无界扫描；业务分类保持原文，不裁剪后改变完成政策。
	if len(errorType) > 4096 || !utf8.ValidString(errorType) || len(summary) > MaxRunFinishInputBytes || !utf8.ValidString(summary) {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	root := r.barrier.beginning.description
	k := &Keyspace{state: r.barrier.beginning.prepared.declaration.keyspace}
	indexes, err := k.Shard(root.RootScheduleShard)
	if err != nil {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	job, err := k.Job(root.RootScheduleShard, root.RootJobName)
	if err != nil {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	run, err := k.Run(root.RootScheduleShard, root.RootRunID)
	if err != nil {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	config := r.config
	limit := int(config.MaxResultSummaryBytes)
	if len(summary) > limit {
		// 共享摘要只保留完整UTF-8字符，不能将半个编码单元带入普通根结果。
		for limit > 0 && !utf8.RuneStart(summary[limit]) {
			limit--
		}
		summary = summary[:limit]
	}
	summary, errorType = strings.Clone(summary), strings.Clone(errorType)
	state, result := StateCancelled, "CANCELLED"
	if errorType == "WAIT_TIMEOUT" {
		state = StateFailed
	}
	if errorType == "JOB_DELETED" {
		result = "JOB_DELETED"
	}
	v := FanoutAbsentCreationCancelRootRequestDescription{
		Qualifier:                root.Qualifier,
		Namespace:                root.Namespace,
		RootScheduleShard:        root.RootScheduleShard,
		FanoutBucket:             root.Bucket,
		RootRunID:                root.RootRunID,
		FanoutID:                 root.FanoutID,
		RootAttempt:              root.RootAttempt,
		RootJobName:              root.RootJobName,
		FinalizationIntentDigest: r.description.IntentDigest,
		Confirmation:             *finalized.description,
		RootState:                state,
		ResultCode:               result,
		ErrorType:                errorType,
		ResultSummary:            summary,
		Keys: [6]string{
			run,
			indexes.Waiting,
			indexes.Running,
			indexes.Visible,
			job.WaitQueue,
			indexes.Completion,
		},
		Arguments: [11]string{
			root.RootRunID,
			root.FanoutID,
			strconv.FormatInt(int64(root.RootAttempt), 10),
			"CANCELLED",
			errorType,
			strconv.FormatInt(config.FanoutMaxWaitMillis, 10),
			summary,
			root.RootJobName,
			strconv.FormatInt(config.RunRetentionMillis, 10),
			strconv.FormatInt(config.VisibilityTimeoutMillis, 10),
			indexes.Prefix,
		},
	}
	original, err := (&FanoutAbsentCreationCancelFinalizationRequest{state: r}).Description()
	if err != nil {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	material, err := json.Marshal(struct {
		Config   RuntimeConfig
		Original FanoutAbsentCreationCancelFinalizationRequestDescription
		Request  FanoutAbsentCreationCancelRootRequestDescription
	}{
		Config:   config,
		Original: original,
		Request:  v,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutAbsentCreationCancelRootRequest
	}
	digest := framedJobDigest("fanout_absent_creation_cancel_root_request", s.layout.description.Fingerprint, string(material))
	v.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutAbsentCreationCancelRootRequest{state: &fanoutAbsentCreationCancelRootRequestState{
		finalized:   r,
		description: v,
	}}, nil
}

// Description 业务作用：显式交付原普通根收尾坐标、完整最终确认及业务结果映射，不重新计时或取得当前完成权威。
// 参数说明: 无。
// 返回：独立标量和数组副本，修改不影响原请求；空句柄拒绝。不表示普通根、串行槽、定义fence或桶后置仍允许回填。
func (r *FanoutAbsentCreationCancelRootRequest) Description() (FanoutAbsentCreationCancelRootRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutAbsentCreationCancelRootRequestDescription{}, ErrFanoutAbsentCreationCancelRootRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持普通根、业务分类、摘要及最终事件材料私有。
// 参数说明: 无。
// 返回：固定整桶缺席取消普通根请求类别，不写入共享状态。
func (r FanoutAbsentCreationCancelRootRequest) String() string {
	return "job.FanoutAbsentCreationCancelRootRequest"
}

// GoString 业务作用：详细格式化仍不展开普通根收尾控制材料。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutAbsentCreationCancelRootRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录根身份、事件ID或业务摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不授予普通完成、对账或清理资格。
func (r FanoutAbsentCreationCancelRootRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
