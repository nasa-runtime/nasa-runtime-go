package job

import (
	"encoding/base64"
	"strings"
)

// freezeFanoutExecution 业务作用：将同次最终原子校验的载荷与稳定分片身份冻结为真实Fanout执行，不伪造普通Run的定义状态。
// 参数说明：
// - record：同次完整原材料，最终只读脚本已逐字节复验其参数及控制字段。
// - token：本地 owner 已取得且由同次原子加载确认的当前 fence。
// 返回：载荷预算、Base64、编码和原声明合同全部成立时的冻结上下文；不调用业务解码、不授予新窗口。
func (s *fanoutAttemptState) freezeFanoutExecution(record *FanoutShardRecord, token int64) (*executionState, error) {
	d := record.description
	limit := int(s.profile.description.Config.MaxParameterBytes)
	if len(d.ParameterPayload) > base64.StdEncoding.EncodedLen(limit) {
		return nil, ErrExecutionLimit
	}
	if strings.ContainsAny(d.ParameterPayload, "\r\n") {
		return nil, ErrExecutionRecord
	}
	body, err := base64.StdEncoding.Strict().DecodeString(d.ParameterPayload)
	if err != nil {
		return nil, ErrExecutionRecord
	}
	payload, err := NewPayload(PayloadConfig{
		SchemaID: d.SchemaID,
		Codec:    d.WireCodec,
		Bytes:    body,
		MaxBytes: limit,
	})
	if err != nil {
		return nil, ErrExecutionRecord
	}
	definition := &Definition{state: s.request.accept.notification.receiver.definition}
	if err := definition.ValidatePayload(payload); err != nil {
		return nil, ErrExecutionContract
	}
	n := s.request.accept.description.Notification
	return &executionState{
		fanoutOwner: s,
		fanout: &fanoutContextState{
			description: FanoutContextDescription{
				FanoutID:           d.FanoutID,
				RootRunID:          d.RootRunID,
				SnapshotID:         d.SnapshotID,
				ShardIndex:         d.ShardIndex,
				ShardTotal:         d.ShardTotal,
				Seq:                d.Seq,
				ExecutionKey:       d.ExecutionKey,
				TargetNodeIdentity: d.TargetNodeIdentity,
				TargetStartupID:    d.TargetStartupID,
				AssignmentEpoch:    d.AssignmentEpoch,
			},
		},
		description: ExecutionDescription{
			Qualifier:        d.Qualifier,
			Namespace:        d.Namespace,
			Shard:            d.Bucket,
			RunID:            n.ShardRunID,
			JobName:          d.WorkerName,
			WorkerName:       d.WorkerName,
			Attempt:          d.Attempt,
			AttemptToken:     token,
			ContractRevision: d.ContractRevision,
			SchemaID:         d.SchemaID,
			WireCodec:        d.WireCodec,
			ProtocolVersion:  d.ProtocolVersion,
			PayloadSize:      len(body),
		},
		payload: payload.state,
	}, nil
}

// fanoutExecutionReplyError 业务作用：把共用最终裁决的固定拒绝翻译为只读加载错误，不将读失败登记为持久Unknown。
// 参数说明：
// - result：共用解析器确认的单字段拒绝，畸形响应时为空。
// - err：共用解析器的固定错误，不格式化任何动态响应或原异常。
// 返回：有限执行错误；未知形状整体按记录拒绝，不交付部分事实。
func fanoutExecutionReplyError(result *FanoutStartResult, err error) error {
	if err != ErrFanoutStartRejected || result == nil {
		return ErrExecutionRecord
	}
	switch result.description.Code {
	case "STATE_MISMATCH", "NOT_DUE", "DEADLINE_EXPIRED", "INCOMPLETE":
		return ErrExecutionState
	case "IDENTITY_MISMATCH", "INTENT_MISMATCH":
		return ErrExecutionIdentity
	case "CONTRACT_MISMATCH":
		return ErrExecutionContract
	case "STORAGE_MISMATCH", "RETENTION_LIMIT":
		return ErrExecutionStorage
	case "CLOCK_MISMATCH":
		return ErrExecutionClock
	case "LEASE_EXPIRED":
		return ErrFanoutAttemptExpired
	case "FENCING_REGRESSION":
		return ErrExecutionFencing
	case "LIMIT":
		return ErrExecutionLimit
	default:
		return ErrExecutionRecord
	}
}
