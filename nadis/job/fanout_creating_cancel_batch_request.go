package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
)

var ErrFanoutCreatingCancelBatchRequest = errors.New("nadis/job: creating cancellation batch declaration rejected")

type FanoutCreatingCancelBatchRequestDescription struct {
	Publication           FanoutCreatingPublicationDescription
	BatchIndex            int32
	BatchCount            int32
	Start                 int32
	Count                 int32
	PresentCount          int32
	AbsentCount           int32
	AlreadyCancelledCount int32
	IntentDigest          string
	Keys                  []string
}

type FanoutCreatingCancelBatchRequest struct {
	state *fanoutCreatingCancelBatchRequestState
}

type fanoutCreatingCancelBatchRequestState struct {
	publication *fanoutCreatingPublicationState
	description FanoutCreatingCancelBatchRequestDescription
}

// NewFanoutCreatingCancelBatchRequest 业务作用：按原完整创建发布观察固定不重叠的有界取消范围，缺席责任与物理取消计数分别保留。
// 参数说明：
// - publication：本profile同私有来源及完整配置的真实创建发布观察，全量至少含一个未确认且当前缺席成员。
// - batchIndex：按原FanoutCleanupBatchSize划分的零起点批次编号，不能越界或选择重叠的任意区间。
// 返回：纯内存不可变请求，绑定原全量控制、创建计划、完整配置、所有预检坐标及本次作用范围；来源、观察、范围或编码预算不成立整体拒绝。不访问Redis、不取消成员、登记缺席、补stub或计数、发布终态，也不授予无需当前复验的动作权。
func (p *RuntimeProfile) NewFanoutCreatingCancelBatchRequest(publication *FanoutCreatingPublication, batchIndex int) (*FanoutCreatingCancelBatchRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if publication == nil || publication.state == nil || publication.state.batch == nil || publication.state.plan == nil {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	r := publication.state
	if r.batch.keyspace != s.layout.keyspace || r.batch.config != s.description.Config {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	v, err := (&FanoutCreatingPublication{state: r}).Description()
	if err != nil {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	total, size := int64(v.Batch.Root.ShardTotal), int64(r.batch.config.FanoutCleanupBatchSize)
	// 只声明创建缺席域；全物理成员仍沿既有取消流程，不能用新入口绕过原动作修订与部分发布责任。
	if total <= 0 || total > MaxSnapshotMembers || size <= 0 || v.UnconfirmedAbsentShardCount <= 0 || v.Batch.Root.State != FanoutRootCancelling || v.Batch.Start != 0 || int64(v.Batch.Count) != total || len(v.Batch.Shards) != int(total) {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	count := (total-1)/size + 1
	// 先限制编号再相乘，极大配置或平台int宽度不能形成溢出区间和越界作用范围。
	if batchIndex < 0 || int64(batchIndex) >= count {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	start := int64(batchIndex) * size
	length := min(size, total-start)
	d := FanoutCreatingCancelBatchRequestDescription{
		BatchIndex: int32(batchIndex),
		BatchCount: int32(count),
		Start:      int32(start),
		Count:      int32(length),
	}
	for index := start; index < start+length; index++ {
		row := v.Batch.Shards[index]
		if row.Exists {
			d.PresentCount++
			if row.State == StateCancelled {
				d.AlreadyCancelledCount++
			}
		} else {
			d.AbsentCount++
		}
	}
	k := &Keyspace{state: s.layout.keyspace}
	indices, err := k.Fanout(v.Batch.Root.Bucket)
	if err != nil {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	root, err := k.FanoutRoot(v.Batch.Root.FanoutID)
	if err != nil {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	// 预检保留全量根、账本及物理控制坐标，分批只限制副作用范围，不能把其它片的责任从证明中裁掉。
	d.Keys = []string{root, indices.Roots, indices.Receipts, indices.Ready, indices.Leases}
	for _, batch := range r.plan.batches {
		d.Keys = append(d.Keys, batch.description.Keys[1:]...)
	}
	if len(d.Keys) != 5+int(total) {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	config, err := json.Marshal(r.batch.config)
	if err != nil {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	observation, err := json.Marshal(v)
	if err != nil || len(observation) > MaxFanoutCreatingPublicationBytes {
		return nil, ErrFanoutCreatingCancelBatchRequest
	}
	parts := []string{
		"fanout_creating_cancel_batch_request",
		s.layout.description.Fingerprint,
		s.description.Fingerprint,
		string(config),
		string(observation),
		strconv.FormatInt(int64(d.BatchIndex), 10),
		strconv.FormatInt(int64(d.BatchCount), 10),
		strconv.FormatInt(start, 10),
		strconv.FormatInt(length, 10),
	}
	parts = append(parts, d.Keys...)
	digest := framedJobDigest(parts...)
	d.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutCreatingCancelBatchRequest{state: &fanoutCreatingCancelBatchRequestState{
		publication: r,
		description: d,
	}}, nil
}

// Description 业务作用：显式交付原全量创建观察与固定有界范围，副本修改不能改变后续请求身份。
// 参数说明: 无。
// 返回：完整控制及坐标的独立副本；空句柄拒绝。AbsentCount只是本范围未确认且当前缺席数量，不是已登记取消或历史未发布证明；本请求不执行持久动作，也不释放任何真实业务责任。
func (r *FanoutCreatingCancelBatchRequest) Description() (FanoutCreatingCancelBatchRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCreatingCancelBatchRequestDescription{}, ErrFanoutCreatingCancelBatchRequest
	}
	d := r.state.description
	publication, err := (&FanoutCreatingPublication{state: r.state.publication}).Description()
	if err != nil {
		return FanoutCreatingCancelBatchRequestDescription{}, ErrFanoutCreatingCancelBatchRequest
	}
	d.Publication = publication
	d.Keys = append([]string(nil), d.Keys...)
	return d, nil
}

// String 业务作用：默认格式化保持原观察、作用范围、路由和控制摘要私有。
// 参数说明: 无。
// 返回：固定创建取消请求类别，不访问或改变持久记录。
func (r FanoutCreatingCancelBatchRequest) String() string {
	return "job.FanoutCreatingCancelBatchRequest"
}

// GoString 业务作用：详细格式化不展开创建取消请求的原控制材料。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutCreatingCancelBatchRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录业务身份、取消原因、范围或摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不取得执行、取消、终态或清理权。
func (r FanoutCreatingCancelBatchRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
