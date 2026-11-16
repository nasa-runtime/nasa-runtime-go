package job

import (
	"errors"
	"log/slog"
	"strings"
	"unicode/utf8"
)

var ErrOutcome = errors.New("nadis/job: handler outcome rejected")

type OutcomeDescription struct {
	Code    ResultCode
	Summary string
}

type Outcome struct {
	description *OutcomeDescription
}

// NewOutcome 业务作用：冻结Handler对本次attempt的明确业务结局及有界摘要，避免从错误正文或零值推断成功。
// 参数说明：
// - code：SUCCESS、RETRY、FAIL_PERMANENT、CANCELLED或TIMEOUT之一，不使用本地枚举序号作为协议值。
// - summary：最多MaxRunFinishInputBytes的合法UTF-8文本，调用方负责排除敏感材料；构造时原样保留。
// 返回：独立不可变业务结果；未知结果、非法文本或超量整体拒绝。不执行Handler、截断持久摘要、提交终态或保证重试一定发生。
func NewOutcome(code ResultCode, summary string) (*Outcome, error) {
	if _, err := code.WireName(); err != nil || len(summary) > MaxRunFinishInputBytes || !utf8.ValidString(summary) {
		return nil, ErrOutcome
	}
	return &Outcome{description: &OutcomeDescription{
		Code:    code,
		Summary: strings.Clone(summary),
	}}, nil
}

// Description 业务作用：显式交付业务结果及摘要的值副本，供宿主按原执行责任构造持久完成意图。
// 参数说明: 无。
// 返回：完整结果；空或零句柄拒绝，改写副本不改变原结果，不证明业务已经退出或完成CAS成功。
func (o *Outcome) Description() (OutcomeDescription, error) {
	if o == nil || o.description == nil {
		return OutcomeDescription{}, ErrOutcome
	}
	return *o.description, nil
}

// NewRunFinishRequestFromOutcome 业务作用：将显式Handler结果绑定到原普通attempt完成请求，保留来源、token及持久摘要预算的既有门禁。
// 参数说明：
// - declaration：本profile原私有Keyspace及完整运行配置的普通任务声明。
// - runID：32字符小写hex运行身份，不证明当前owner仍有效。
// - attemptToken：共同精确整数域内的正持久token。
// - outcome：NewOutcome形成的完整不可变业务结果，空或零句柄拒绝。
// 返回：独立冻结完成请求；非法来源、角色、身份、token或结果整体拒绝且无Redis调用，摘要按原MaxResultSummaryBytes在UTF-8字符边界截断。不确认Handler实际退出或提交远端状态。
func (p *RuntimeProfile) NewRunFinishRequestFromOutcome(
	declaration *ExecutorDeclaration,
	runID string,
	attemptToken int64,
	outcome *Outcome,
) (*RunFinishRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if outcome == nil || outcome.description == nil {
		return nil, ErrOutcome
	}
	return p.NewRunFinishRequest(
		declaration,
		runID,
		attemptToken,
		outcome.description.Code,
		outcome.description.Summary,
	)
}

// String 业务作用：默认格式化不隐式展开可能包含业务材料的结果摘要。
// 参数说明: 无。
// 返回：固定类别摘要。
func (o Outcome) String() string {
	return "job.Outcome"
}

// GoString 业务作用：详细格式化仍要求显式读取结果正文。
// 参数说明: 无。
// 返回：固定类别摘要，不展开结果码或摘要。
func (o Outcome) GoString() string {
	return o.String()
}

// LogValue 业务作用：结构日志不自动记录Handler结果的原始业务摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不触发持久提交或错误正文转换。
func (o Outcome) LogValue() slog.Value {
	return slog.StringValue(o.String())
}
