package job

import (
	"encoding/json"
	"strconv"
)

const creatingCleanupControlPacketBytes = 1024 * 1024

type fanoutCreatingCleanupCoordinate struct {
	PlanIntentDigest    string
	CleanupIntentDigest string
	RootOrigin          State
	Index               int32
	Start               int32
	Count               int32
	PhysicalCount       int32
	AbsentCount         int32
	IntentDigest        string
}

type fanoutCreatingCleanupControlPacket struct {
	Cleanup                 FanoutCancelCleanupRequestDescription
	Batch                   fanoutCreatingCleanupCoordinate
	Previous                *FanoutCreatingCancelCleanupBatchResultDescription
	PreviousRootDigest      string
	PreviousOwnership       []string
	PreviousOwnershipDigest string
	PreviousRootFields      [][2]string
	FinalRoot               map[string]string
	RootCandidates          []string
	SingleParameterLimit    int64
	TotalParameterLimit     int64
	ResultSummaryLimit      int64
}

type fanoutCreatingCleanupPrevious struct {
	description FanoutCreatingCancelCleanupBatchResultDescription
	confirmed   *fanoutCreatingCleanupBatchConfirmation
}

// fanoutCreatingCleanupPacket 业务作用：保留原完整只读PEEK布局，并追加本批与真实前批控制见证，不把坐标描述或任意批号当作删除授权。
// 参数说明：
// - request：入口已核对来源、完整配置与原连续范围及物理和缺席分类的私有批次副本。
// - previous：入口已核对同一计划及精确前批或同批身份的已知确认副本；首批为nil。
// 返回：旧7+N键加本批原目标inbox、旧43+2N参数加至多1MiB控制包及最终根模板；纯规划不读取时钟或访问Redis。调用者须先占Source覆盖全量编码与原创建摘要工作，不重复把全量逐片元数据塞入控制包。
func (s *runtimeProfileState) fanoutCreatingCleanupPacket(request *FanoutCreatingCancelCleanupBatchRequest, previous *fanoutCreatingCleanupPrevious) ([]string, []any, map[string]string, error) {
	if request == nil || request.state == nil || request.state.cleanup == nil || request.state.cleanup.reconciled == nil {
		return nil, nil, nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	plan, batch := request.state, request.description
	keys, args, err := s.creatingCancelReconciliationPlan(plan.cleanup.reconciled)
	if err != nil || len(args) != 43+2*int(plan.cleanup.description.ShardTotal) || args[29+2*int(plan.cleanup.description.ShardTotal)] != "PEEK" || len(keys) != 7+int(plan.cleanup.description.ShardTotal) ||
		len(batch.Keys) != 7+2*int(batch.Count) || batch.Count < 1 {
		return nil, nil, nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	finalFields, err := s.fanoutCreatingCleanupFinalFields(plan)
	if err != nil || len(finalFields) != 49 {
		return nil, nil, nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	candidates, err := fanoutCreatingCleanupRootCandidates(plan)
	if err != nil {
		return nil, nil, nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	config := plan.proof.publication.batch.config
	packet := fanoutCreatingCleanupControlPacket{
		Cleanup: plan.cleanup.description,
		Batch: fanoutCreatingCleanupCoordinate{
			PlanIntentDigest:    plan.intent,
			CleanupIntentDigest: plan.cleanup.description.IntentDigest,
			RootOrigin:          plan.cleanup.description.RootOrigin,
			Index:               batch.Index,
			Start:               batch.Start,
			Count:               batch.Count,
			PhysicalCount:       batch.PhysicalCount,
			AbsentCount:         batch.AbsentCount,
			IntentDigest:        batch.IntentDigest,
		},
		FinalRoot:            finalFields,
		RootCandidates:       candidates,
		SingleParameterLimit: ((int64(config.MaxParameterBytes) + 2) / 3) * 4,
		TotalParameterLimit:  ((int64(config.FanoutMaxTotalParameterBytes)+2)/3)*4 + int64(plan.cleanup.description.ShardTotal)*4,
		ResultSummaryLimit:   int64(config.MaxResultSummaryBytes),
	}
	if previous != nil {
		if previous.confirmed == nil {
			return nil, nil, nil, ErrFanoutCreatingCancelCleanupBatchRequest
		}
		view := previous.description
		packet.Previous = &view
		packet.PreviousRootDigest = previous.confirmed.rootDigest
		packet.PreviousOwnership = append([]string{}, previous.confirmed.ownership...)
		packet.PreviousOwnershipDigest = previous.confirmed.ownershipDigest
		packet.PreviousRootFields = make([][2]string, len(previous.confirmed.rootFields))
		for index, field := range previous.confirmed.rootFields {
			packet.PreviousRootFields[index] = [2]string{field.name, strconv.FormatInt(field.length, 10)}
		}
	}
	for index := int32(0); index < batch.Count; index++ {
		keys = append(keys, batch.Keys[8+2*index])
	}
	encoded, err := json.Marshal(packet)
	if err != nil || len(encoded) > creatingCleanupControlPacketBytes {
		return nil, nil, nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	args = append(args, string(encoded))
	return keys, args, finalFields, nil
}
