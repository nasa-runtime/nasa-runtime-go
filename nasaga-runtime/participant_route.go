package nasaga_runtime

import (
	"context"
	"fmt"
)

const participantCommandType = "saga.command"

var errParticipantRolledBack = fmt.Errorf("%w: transaction rolled back", ErrParticipantExecutionUnavailable)

// ParticipantCommandRoute 绑定一个受信来源与唯一参与方步骤，不接受载荷自报的发送者。
type ParticipantCommandRoute struct {
	Executor         *ParticipantExecutor
	Producer         string
	Definition       DefinitionKey
	DefinitionDigest string
	Step             string
	MaxCommandBytes  int
	MaxPayloadBytes  int
}

// valid 业务作用：在安装传输前复核生产者、定义、步骤和本地容量。
// 参数说明：无。
// 返回：仅执行器已登记确切步骤、摘要一致且正文限制合法时为真。
func (r ParticipantCommandRoute) valid() bool {
	if r.Executor == nil || r.Executor.producer != r.Producer || !validPayloadLimit(r.MaxCommandBytes) ||
		!validPayloadLimit(r.MaxPayloadBytes) || r.MaxPayloadBytes > r.MaxCommandBytes {
		return false
	}
	binding, ok := r.Executor.steps[capabilityStepKey{
		definition: r.Definition,
		step:       r.Step,
	}]
	return ok && binding.digest == r.DefinitionDigest
}

// deliver 业务作用：在任何事务副作用之前把已认证通道和完整命令派生身份绑定。
// 参数说明：
// - ctx：单次投递期限及取消。
// - body：命令原文。
// - eventID：传输另行提供的命令标识，未声明时为空。
// - trace：可选的收据链路。
// 返回：仅原事务已提交或已确认重复时成功，冲突返回确定拒绝，未确认保留重投。
func (r ParticipantCommandRoute) deliver(ctx context.Context, body []byte, eventID, trace string) (ParticipantDelivery, error) {
	command, err := DecodeParticipantCommand(body, r.MaxCommandBytes, r.MaxPayloadBytes)
	if err != nil {
		return 0, ErrParticipantExecutionContract
	}
	id := command.Identity()
	// 已认证的生产者仍不能跨租户、定义或步骤借用当前路由。
	if id.Definition != r.Definition || id.DefinitionDigest != r.DefinitionDigest || id.Step != r.Step ||
		eventID != "" && id.CommandID != eventID {
		return 0, ErrParticipantExecutionContract
	}
	return r.Executor.dispatchCommand(ctx, r.Producer, command, trace)
}
