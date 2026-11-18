package job

import (
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"strconv"
)

type FanoutDeliveryBatchRequestDescription struct {
	PlanIntentDigest string
	Index            int32
	Start            int32
	Count            int32
	AdvanceCursor    bool
	Targets          []FanoutDeliveryTarget
	Keys             []string
	Arguments        []string
	IntentDigest     string
}

type FanoutDeliveryBatchRequest struct {
	state       *fanoutDeliveryPlanState
	description FanoutDeliveryBatchRequestDescription
}

// Batch 业务作用：按原冻结批量形成稳定连续范围与共同投递线坐标，不把任意批号当作当前游标推进许可。
// 参数说明：
// - index：从零开始且小于原BatchCount的首次投递批次。
// 返回：至多4MiB的独立批次或范围错误；两控制键后逐成员shard/inbox/notify，四头参数后逐成员seq/epoch/shardRunId/receiptTimeout。纯内存，不检查当前assignment或持久投递进度。
func (p *FanoutDeliveryPlan) Batch(index int) (*FanoutDeliveryBatchRequest, error) {
	if p == nil || p.state == nil || index < 0 || int64(index) >= int64(p.state.description.BatchCount) {
		return nil, ErrFanoutDeliveryBatchRequest
	}
	s := p.state
	plan := s.description
	start := int32(index) * plan.BatchSize
	count := min(plan.BatchSize, plan.ShardTotal-start)
	targets := append([]FanoutDeliveryTarget{}, plan.Targets[start:start+count]...)
	keys := append([]string{}, plan.Keys[:2]...)
	keys = append(keys, plan.Keys[2+3*int(start):2+3*int(start+count)]...)
	arguments := make([]string, 4, 4+4*int(count))
	arguments[0], arguments[1], arguments[2], arguments[3] = strconv.FormatInt(int64(count), 10), plan.Beginning.FanoutID, plan.PublishCommand, "1"
	for _, target := range targets {
		arguments = append(arguments, strconv.FormatInt(target.Seq, 10), strconv.FormatInt(target.AssignmentEpoch, 10), target.ShardRunID, strconv.FormatInt(plan.Beginning.ReceiptTimeoutMillis, 10))
	}
	description := FanoutDeliveryBatchRequestDescription{
		PlanIntentDigest: plan.IntentDigest,
		Index:            int32(index),
		Start:            start,
		Count:            count,
		AdvanceCursor:    true,
		Targets:          targets,
		Keys:             keys,
		Arguments:        arguments,
	}
	material, err := json.Marshal(description)
	if err != nil || len(material) > MaxFanoutDeliveryBatchBytes {
		return nil, ErrFanoutDeliveryBatchRequest
	}
	digest := framedJobDigest("fanout_initial_delivery_batch", plan.IntentDigest, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutDeliveryBatchRequest{
		state:       s,
		description: description,
	}, nil
}

// Description 业务作用：交付首次投递的原连续范围及完整线坐标副本，不能从公开材料恢复私有等待权威。
// 参数说明: 无。
// 返回：目标、键和参数切片均独立；空句柄拒绝。不证明游标、assignment、TTL或消息仍处于允许首次投递的阶段。
func (r *FanoutDeliveryBatchRequest) Description() (FanoutDeliveryBatchRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutDeliveryBatchRequestDescription{}, ErrFanoutDeliveryBatchRequest
	}
	v := r.description
	v.Targets = append([]FanoutDeliveryTarget{}, v.Targets...)
	v.Keys = append([]string{}, v.Keys...)
	v.Arguments = append([]string{}, v.Arguments...)
	return v, nil
}

// String 业务作用：默认格式化不展开首次分片、inbox或通知坐标。
// 参数说明: 无。
// 返回：固定批次类别，不执行持久操作。
func (r FanoutDeliveryBatchRequest) String() string {
	return "job.FanoutDeliveryBatchRequest"
}

// GoString 业务作用：详细格式化保持原目标与参数私有。
// 参数说明: 无。
// 返回：固定批次类别。
func (r FanoutDeliveryBatchRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录投递目标、根身份或等待控制。
// 参数说明: 无。
// 返回：固定字符串属性，不表示消息已经发布。
func (r FanoutDeliveryBatchRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
