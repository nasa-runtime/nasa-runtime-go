package job

import (
	_ "embed"
	"encoding/hex"
	"encoding/json"
)

//go:embed lua/verify_fanout_creating_cancel_ledger.lua
var verifyFanoutCreatingCancelLedgerScript string

// fanoutCreatingCancelLedgerDigest 业务作用：让创建取消动作与最终证据读取绑定同一完整配置、原创建计划和取消保护，不以单个批次摘要替代共同权威。
// 参数说明：
// - plan：同私有来源及完整配置的原Add计划，携带真实Begin及Prepare确认。
// - root：同一批次原取消根合同及原因，只用于冻结共同账身份，不代表当前执行权。
// 返回：相同共同策略的规范SHA256文本；来源、配置、身份或保护派生不成立整体拒绝，不访问Redis或重新计时。
func (s *runtimeProfileState) fanoutCreatingCancelLedgerDigest(plan *fanoutAddShardsRequestState, root FanoutRootRecordDescription) (string, error) {
	if plan == nil || len(plan.batches) == 0 || plan.batches[0].begun == nil || plan.batches[0].begun.prepared.declaration.keyspace != s.layout.keyspace || plan.batches[0].config != s.description.Config || plan.description.FanoutID != root.FanoutID || plan.description.ShardTotal != root.ShardTotal {
		return "", ErrFanoutCreatingPublicationRequest
	}
	_, protection, err := s.fanoutCancelPlan(root, root.CancelReason)
	if err != nil {
		return "", ErrFanoutCreatingPublicationRequest
	}
	config, err := json.Marshal(s.description.Config)
	if err != nil {
		return "", ErrFanoutCreatingPublicationRequest
	}
	ledger := framedJobDigest("fanout_creating_cancel_ledger", s.layout.description.Fingerprint, s.description.Fingerprint, string(config), plan.description.PlanDigest, protection[16].(string))
	return hex.EncodeToString(ledger[:]), nil
}
