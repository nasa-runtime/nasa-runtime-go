package job

import (
	"context"
	_ "embed"
	"strings"
)

//go:embed lua/native_fanout_claim.lua
var nativeFanoutClaimTemplate string

var nativeFanoutGuard = strings.Replace(nativeFanoutClaimTemplate, "-- NATIVE_BUCKET", readNativeFanoutInitialDeliveryScript, 1)

// readNativeFanoutClaim 业务作用：在当前来源额度内证明原生提交、冻结成员、物理分片和本次投递属于同一批次。
// 参数说明：
// - ctx：从接收或领取入口延续的总期限。
// - r：本地处理器绑定的不可变分片请求。
// 返回：只供当前执行链使用的原生证据。未提交、缺少事件、存在扩展控制或当前序号未发布时拒绝。
func (s *runtimeProfileState) readNativeFanoutClaim(ctx context.Context, r *fanoutAcceptRequestState) (*FanoutDeliveryRootProofRecord, error) {
	d := r.description
	n := d.Notification
	record, err := s.layout.readFanoutRootFields(ctx, n.FanoutID, n.Keys[0])
	if err != nil || s.checkNativeFanoutInitialDeliveryRoot(record) != nil {
		return nil, ErrFanoutDeliveryProofRecord
	}
	v := *record.description
	// 首投游标只界定发布前缀，不能代替本次声明、普通根和分片身份。
	if v.State != FanoutRootCommitted || v.RootRunID != d.RootRunID || v.ShardTotal != d.ShardTotal ||
		v.WorkerName != n.Receiver.WorkerName || v.ContractRevision != n.Receiver.ContractRevision ||
		v.SchemaID != n.Receiver.SchemaID || v.WireCodec != d.WireCodec || int64(v.DeliveryCursor) <= n.Seq {
		return nil, ErrFanoutDeliveryProofSource
	}
	observed, err := s.readNativeFanoutInitialBucket(ctx, v)
	if err != nil || observed == nil || observed.origin != d.OriginExecutorID || observed.description.SnapshotID != d.SnapshotID {
		return nil, ErrFanoutDeliveryProofRecord
	}
	return &FanoutDeliveryRootProofRecord{
		request: r,
		native:  observed,
		description: FanoutDeliveryRootProofRecordDescription{
			RootAttempt:         v.RootAttempt,
			RootScheduleShard:   v.RootScheduleShard,
			DeliveryCursor:      v.DeliveryCursor,
			CommittedAt:         observed.description.CommittedAt,
			CompletionID:        observed.description.CommitEventID,
			RequestIntentDigest: d.IntentDigest,
		},
	}, nil
}

// verifyNativeFanoutWait 业务作用：在桶证据之后复核普通根仍在等待原批次，限制跨槽执行窗口。
// 参数说明：
// - ctx：同次桶读取与普通槽复验的总期限。
// - r：本地接收链固定的原分片请求。
// - proof：当前原生桶的完整只读观察。
// 返回：保留普通槽实测时刻和原截止的当前许可。创建未交接、删除、取消或等待已到期时拒绝。
func (s *runtimeProfileState) verifyNativeFanoutWait(ctx context.Context, r *fanoutAcceptRequestState, proof *FanoutDeliveryRootProofRecord) (*FanoutAcceptRootVerification, error) {
	o := proof.native
	window := o.description
	k := &Keyspace{state: s.layout.keyspace}
	if err := s.readNativeFanoutInitialWait(ctx, k, o.root, &window, o.origin, o.started); err != nil {
		return nil, ErrFanoutAcceptRootVerification
	}
	return &FanoutAcceptRootVerification{
		request: r,
		proof:   proof,
		description: &FanoutAcceptRootVerificationDescription{
			Root: FanoutRootWaitingResultDescription{
				Code:           FanoutRootWaitingAdopted,
				State:          StateWaitingChildren,
				WaitDeadlineAt: window.WaitDeadlineAt,
				RedisNow:       window.OrdinaryObservedAt,
			},
			RequestIntentDigest:  r.description.IntentDigest,
			BucketDeliveryCursor: window.Cursor,
			CommittedAt:          window.CommittedAt,
		},
	}, nil
}

// nativeClaimPacket 业务作用：将原生证据和当前操作合并成同槽命令，避免检查后发生换根、换目标或计数变化。
// 参数说明：
// - script：当前接收、领取、加载、续租或结算的受保护脚本。
// - keys：该操作原有的同槽键。
// - args：该操作原有的受检参数。
// - o：当前原生提交及派生键。扩展合同保持为空。
// 返回：扩展合同沿用原命令，原生合同附加不可变物理坐标并在同一次执行中复验全部原生证据。
func nativeClaimPacket(script string, keys []string, args []any, o *nativeInitialDeliveryObservation) (string, []string, []any) {
	if o == nil {
		return script, keys, args
	}
	args = append(args, len(keys), len(args), o.description.CommitEventID, o.description.CommittedAt, o.expectedState)
	args = append(args, o.arguments...)
	// 原命令长度位于尾部，原生复验脚本据此拆分两组显式同槽坐标。
	args = append(args, len(o.arguments))
	return nativeFanoutGuard + "\n" + strings.Replace(script, "local nativeClaim = false", "local nativeClaim = nativeEvidence", 1), append(keys, o.keys...), args
}

// fanoutMaintenancePacket 业务作用：为唤醒、重发或容量等待选择同槽复验，原生候选必须有独立提交事件和完整首投证据。
// 参数说明：
// - ctx：已占用来源额度的原命令期限。
// - id：已复算的批次标识。
// - root：该批次的原根键。
// - script：保留全部扩展账门禁的原操作。
// - keys：原操作的同槽键。
// - args：原操作冻结的控制参数。
// 返回：原生证据完整时附带同槽复验。根已关闭或证据不足时只允许原操作裁决陈旧或拒绝，不开放原生写入。
func (s *runtimeProfileState) fanoutMaintenancePacket(ctx context.Context, id, root, script string, keys []string, args []any) (string, []string, []any) {
	extended, err := s.layout.source.client.HExists(ctx, root, "commitEventId").Result()
	if err != nil || extended {
		return script, keys, args
	}
	record, err := s.layout.readFanoutRootFields(ctx, id, root)
	if err != nil || s.checkNativeFanoutInitialDeliveryRoot(record) != nil {
		return script, keys, args
	}
	observed, err := s.readNativeFanoutInitialBucket(ctx, *record.description)
	if err != nil || observed == nil {
		return script, keys, args
	}
	observed.expectedState = "RECEIVED"
	if script == retryFanoutReceiptScript || script == retryReassignedFanoutReceiptScript {
		observed.expectedState = "AWAITING_RECEIPT"
	}
	return nativeClaimPacket(script, keys, args, observed)
}

// sameFanoutClaim 业务作用：防止已持权的执行器在重新加载或续租时跨提交或跨合同沿用旧租约。
// 参数说明：
// - previous：本次领取时核实的原生桶，扩展合同为空。
// - current：业务开窗前重新从当前桶取得的原生证据。
// 返回：两次均为扩展合同或同一原生提交时成立。首投游标可前进，提交事件、时刻与快照不得变更。
func sameFanoutClaim(previous, current *nativeInitialDeliveryObservation) bool {
	if previous == nil || current == nil {
		return previous == current
	}
	return previous.description.CommitEventID == current.description.CommitEventID &&
		previous.description.CommittedAt == current.description.CommittedAt &&
		previous.description.Cursor <= current.description.Cursor &&
		previous.origin == current.origin && previous.arguments[18] == current.arguments[18]
}
