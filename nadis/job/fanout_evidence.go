package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

var (
	ErrFanoutEvidenceInput        = errors.New("nadis/job: fanout evidence declaration rejected")
	ErrFanoutEvidenceVerification = errors.New("nadis/job: fanout evidence verification unavailable")
	ErrFanoutEvidenceRejected     = errors.New("nadis/job: fanout evidence refused")
	ErrFanoutEvidenceUnknown      = errors.New("nadis/job: fanout evidence outcome unknown")
)

//go:embed lua/executor_record_fanout_evidence.lua
var recordFanoutEvidenceScript string

type FanoutEvidenceResult struct {
	Code         string
	Count        int64
	UnreadyUntil int64
}

// RecordFanoutEvidence 业务作用：在监视器已裁决当前接收或启动失败时，登记同一稳定节点和原启动的跨根不可用证据。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的调用，来源额度覆盖布局确认、持久写入和结果解释。
// - root：非严格策略下仍开放的原根观察，用于确定证据的唯一批次。
// - shard：本次失败归因的同桶分片，须保留已投递消息与原目标启动和心跳。
// 返回：新累计数、命中阈值的保护截止或确定陈旧结局。无法确认写入时返回Unknown，由监视器按持久证据核对。
func (p *RuntimeProfile) RecordFanoutEvidence(ctx context.Context, root *FanoutRootRecord, shard *FanoutShardRecord) (result FanoutEvidenceResult, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	keys, args, err := s.fanoutEvidencePacket(root, shard)
	if err != nil {
		return result, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutEvidenceResult{}, ErrFanoutEvidenceVerification
			if sent {
				err = ErrFanoutEvidenceUnknown
			}
		}
		// 证据可能已经使当前成员进入保护态，先保留关联任务的真实未决，不通过重发探测结局。
		if sent && err == ErrFanoutEvidenceUnknown {
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutEvidenceVerification
		}
		return result, err
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return result, err
	}
	// 关闭后的监视器不能再降级执行器，本次私有观察只为仍存活的裁决负责。
	if fanoutControlContextClosed(ctx) {
		completed = true
		return result, ErrFanoutEvidenceRejected
	}
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, recordFanoutEvidenceScript, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutEvidenceUnknown
	} else {
		result, err = parseFanoutEvidenceReply(raw, s.description.Config)
	}
	completed = true
	return result, err
}

// fanoutEvidencePacket 业务作用：沿原根和分片的私有观察选择同一registry slot内的证据与执行器坐标。
// 参数说明：
// - root：提供失败策略、原根身份和真实已投递序号范围。
// - shard：提供当前失败归因及原目标的精确身份，正文不进入证据命令。
// 返回：原两键八参数前缀及登记复验控制；来自其它来源、未投递或仍持权的观察拒绝。
func (s *runtimeProfileState) fanoutEvidencePacket(root *FanoutRootRecord, shard *FanoutShardRecord) ([]string, []any, error) {
	if root == nil || root.description == nil || shard == nil || shard.description == nil ||
		root.keyspace != s.layout.keyspace || shard.keyspace != s.layout.keyspace {
		return nil, nil, ErrFanoutEvidenceInput
	}
	r, v := root.description, shard.description
	if (r.State != FanoutRootCommitted && r.State != FanoutRootWaitingChildren) ||
		(r.FailurePolicy != FanoutReassignOnFailure && r.FailurePolicy != FanoutBestEffort) ||
		(v.State != StateAwaitingReceipt && v.State != StateReceived) || v.Owner != "" || v.LeaseUntil != 0 ||
		v.InboxMessageID == "" || v.TargetHeartbeatRevision <= 0 ||
		r.FanoutID != v.FanoutID || r.RootRunID != v.RootRunID || r.ShardTotal != v.ShardTotal ||
		r.WorkerName != v.WorkerName || r.ContractRevision != v.ContractRevision || r.SchemaID != v.SchemaID ||
		r.WireCodec != v.WireCodec || v.Seq < 0 || v.Seq >= int64(r.DeliveryCursor) {
		return nil, nil, ErrFanoutEvidenceInput
	}
	k := &Keyspace{state: s.layout.keyspace}
	registry, err := k.Registry()
	if err != nil {
		return nil, nil, ErrFanoutEvidenceInput
	}
	evidence, err := k.FanoutEvidence(v.TargetNodeIdentity)
	if err != nil {
		return nil, nil, ErrFanoutEvidenceInput
	}
	executorID := v.TargetNodeIdentity + ":" + v.TargetStartupID
	executor, err := k.Executor(executorID)
	if err != nil {
		return nil, nil, ErrFanoutEvidenceInput
	}
	capability, err := k.Capability(v.WorkerName)
	if err != nil {
		return nil, nil, ErrFanoutEvidenceInput
	}
	cfg := s.description.Config
	return []string{registry.Executors, evidence, executor, capability.Members}, []any{
		v.TargetNodeIdentity,
		v.TargetStartupID,
		strconv.FormatInt(v.TargetHeartbeatRevision, 10),
		v.FanoutID,
		strconv.FormatInt(int64(cfg.NodeUnreadyEvidenceCount), 10),
		strconv.FormatInt(cfg.ExecutorExpireMillis, 10),
		strconv.FormatInt(cfg.RegistryGCGraceMillis, 10),
		registry.Prefix,
		executorID,
		strconv.Itoa(MaxSnapshotMembers),
	}, nil
}

// parseFanoutEvidenceReply 业务作用：区分目标变化、普通计入和就绪保护已生效的事实，避免用不完整回复推断计数。
// 参数说明：
// - raw：同一次原子登记命令的原始回复。
// - cfg：本次冻结的证据阈值和保护期。
// 返回：完整结果或已知拒绝；畸形、超量或矛盾的回复整体Unknown。
func parseFanoutEvidenceReply(raw any, cfg RuntimeConfig) (FanoutEvidenceResult, error) {
	var empty FanoutEvidenceResult
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return empty, ErrFanoutEvidenceUnknown
	}
	code, _ := fields[0].(string)
	if len(fields) == 1 {
		switch code {
		case "STALE_STARTUP", "STALE_HEARTBEAT", "NOT_ACTIVE":
			return FanoutEvidenceResult{Code: code}, nil
		case "LIMIT", "STORAGE_MISMATCH", "CLOCK_MISMATCH":
			return FanoutEvidenceResult{Code: code}, ErrFanoutEvidenceRejected
		}
		return empty, ErrFanoutEvidenceUnknown
	}
	count, valid := parseReadyPromotionNumber(fields[1])
	if !valid || count <= 0 {
		return empty, ErrFanoutEvidenceUnknown
	}
	threshold := int64(cfg.NodeUnreadyEvidenceCount)
	if code == "RECORDED" && len(fields) == 2 && count < threshold {
		return FanoutEvidenceResult{
			Code:  code,
			Count: count,
		}, nil
	}
	if code == "MARKED_UNREADY" && len(fields) == 3 && count >= threshold {
		until, valid := parseReadyPromotionNumber(fields[2])
		if valid && until > cfg.ExecutorExpireMillis {
			return FanoutEvidenceResult{
				Code:         code,
				Count:        count,
				UnreadyUntil: until,
			}, nil
		}
	}
	return empty, ErrFanoutEvidenceUnknown
}
