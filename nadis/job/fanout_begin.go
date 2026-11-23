package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"strconv"
	"time"
)

var (
	ErrFanoutBeginRejected     = errors.New("nadis/job: fanout begin refused")
	ErrFanoutBeginVerification = errors.New("nadis/job: fanout begin root verification unavailable")
	ErrFanoutBeginUnknown      = errors.New("nadis/job: fanout begin outcome unknown")
)

//go:embed lua/verify_fanout_begin.lua
var verifyFanoutBeginScript string

//go:embed lua/begin_fanout.lua
var beginFanoutScript string

// BeginFanout 业务作用：在原普通根仍处创建等待时建立同一完整意图的Fanout桶，跨槽只采用原创建截止。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的整次预算，包含原根证明、桶命令、解释及最终日志。
// - request：本profile原私有来源及完整运行参数下，从已确认准备回执派生的冻结桶创建请求。
// 返回：完整OK或ADOPTED及原截止；确定拒绝保留固定类别，根证明不可用时无桶发送，桶发送后异常整体Unknown。不重发或补偿半写、不执行AddShards/Commit或投递，宿主保留原已移交根及未知责任。
func (p *RuntimeProfile) BeginFanout(ctx context.Context, request *FanoutBeginRequest) (result *FanoutBeginResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil {
		return nil, ErrFanoutBeginRequest
	}
	r := request.state
	if r.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config || r.prepared.config != s.description.Config {
		return nil, ErrFanoutBeginRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	proofKeys, proofArgs, err := s.fanoutRootPreparePlan(r.prepared)
	if err != nil {
		return nil, ErrFanoutBeginRequest
	}
	deadline := r.description.PreparedDeadlineAt
	rootDigest := proofArgs[17].(string)
	proofArgs = append(proofArgs, strconv.FormatInt(deadline, 10))
	args := s.fanoutBeginArguments(r, rootDigest)
	// 全部后续调用使用入口冻结的原来源，借用client回调改写公开wrapper不能重定向根证明或桶。
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutBegin(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutBegin(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutBeginVerification
			if sent {
				err = ErrFanoutBeginUnknown
			}
		}
		if sent {
			// 桶发布未知可能已经产生跨槽恢复入口，任务共同保护必须先于低层输出，不能靠元数据注销清账。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutBegin(result, err)
	}()
	s.recoverFanoutBeginCapacity()
	proofStarted := time.Now()
	raw, commandErr := s.layout.source.client.Eval(ctx, verifyFanoutBeginScript, proofKeys, proofArgs...).Result()
	if commandErr != nil {
		completed = true
		return nil, ErrFanoutBeginVerification
	}
	proof, result, err := parseFanoutBeginProof(raw, deadline, r.config.FanoutCreateTimeoutMillis)
	if err != nil {
		completed = true
		return result, err
	}
	safety := r.config.RenewRTTAllowanceMillis + r.config.ClockDriftAllowanceMillis
	usable := proof.CreateDeadlineAt - proof.RedisNow - safety
	if usable <= 0 || time.Since(proofStarted) >= time.Duration(usable)*time.Millisecond {
		completed = true
		return &FanoutBeginResult{
			description: &FanoutBeginResultDescription{Code: FanoutBeginDeadlineExpired},
			rootProof:   true,
		}, ErrFanoutBeginRejected
	}
	rpc, cancel := context.WithDeadline(ctx, proofStarted.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err := layoutCallContext(rpc); err != nil {
		completed = true
		return nil, err
	}
	// 原根证明与桶不处同槽，桶须再核对原截止；这里只发布创建意图，后续每个阶段仍须复验自身权威。
	sent = true
	raw, commandErr = s.layout.source.client.Eval(rpc, beginFanoutScript, r.description.Keys[:], args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutBeginUnknown
	} else {
		result, err = parseFanoutBeginReply(raw, deadline, r.config.FanoutCreateTimeoutMillis)
		if err == nil {
			result.begun = r
		}
	}
	completed = true
	return result, err
}

// fanoutBeginArguments 业务作用：将原共同桶合同与普通根截止、准备摘要一起冻结为完整创建意图。
// 参数说明：
// - request：入口已经核对来源及完整运行参数的原请求。
// - rootDigest：同一原准备请求派生的完整摘要，不从公开描述读取。
// 返回：原十七参数及创建摘要、原截止、根准备摘要；纯内存，不复位任何窗口或丢弃原快照字节。
func (s *runtimeProfileState) fanoutBeginArguments(request *fanoutBeginRequestState, rootDigest string) []any {
	view := request.description
	args := make([]any, 0, 20)
	for _, value := range view.Arguments {
		args = append(args, value)
	}
	return append(args, s.fanoutBeginIntent(view, rootDigest), strconv.FormatInt(view.PreparedDeadlineAt, 10), rootDigest)
}

// fanoutBeginIntent 业务作用：约束原桶创建正文、原准备摘要及两槽声明，使持久材料接续能核对原冻结意图。
// 参数说明：
// - view：原创建坐标、目标快照和固定截止。
// - rootDigest：原普通根准备摘要。
// 返回：完整创建意图摘要，不访问 Redis。
func (s *runtimeProfileState) fanoutBeginIntent(view FanoutBeginRequestDescription, rootDigest string) string {
	parts := append([]string{}, view.Arguments[:]...)
	parts = append(parts, strconv.FormatInt(view.PreparedDeadlineAt, 10), rootDigest, s.layout.description.Fingerprint, s.description.Fingerprint, view.Namespace)
	digest := framedJobDigest(parts...)
	return hex.EncodeToString(digest[:])
}

// parseFanoutBeginProof 业务作用：完整解释原普通根的只读证明，根拒绝不能伪装成已发送桶命令或新的创建期限。
// 参数说明：
// - raw：只读证明的单次有界响应，不调用任意动态对象方法。
// - deadline：原准备完整回执冻结的创建截止。
// - duration：原创建预算，剩余窗口不能比它更大。
// 返回：完整时刻或明确根拒绝；证明协议异常整体verification失败，不产生桶Unknown或部分许可。
func parseFanoutBeginProof(raw any, deadline, duration int64) (FanoutBeginResultDescription, *FanoutBeginResult, error) {
	if fields, ok := raw.([]any); ok && len(fields) == 1 {
		if text, ok := fields[0].(string); ok {
			if text == "DEADLINE_EXPIRED" {
				return FanoutBeginResultDescription{}, &FanoutBeginResult{
					description: &FanoutBeginResultDescription{Code: FanoutBeginDeadlineExpired},
					rootProof:   true,
				}, ErrFanoutBeginRejected
			}
			if code, err := ParseFanoutRootPrepareCode(text); err == nil && code >= FanoutRootPrepareStateMismatch {
				return FanoutBeginResultDescription{}, &FanoutBeginResult{
					description: &FanoutBeginResultDescription{
						Code:            FanoutBeginRootRejected,
						RootRefusalCode: code,
					},
					rootProof: true,
				}, ErrFanoutBeginRejected
			}
		}
	}
	view, err := fanoutBeginTimes(raw, "OK", deadline, duration)
	if err != nil {
		return FanoutBeginResultDescription{}, nil, ErrFanoutBeginVerification
	}
	return view, nil, nil
}

// parseFanoutBeginReply 业务作用：整体解释桶创建或采用回执，缺失、错型或额外字段不能交付部分创建证明。
// 参数说明：
// - raw：一次真实桶命令的完整响应。
// - deadline：原普通根完整准备确认保留的截止。
// - duration：原创建总预算，成功时刻须处于原剩余窗口。
// 返回：完整成功或单项固定拒绝；未知或协议矛盾整体Unknown，绝不自动补索引或重发。
func parseFanoutBeginReply(raw any, deadline, duration int64) (*FanoutBeginResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return nil, ErrFanoutBeginUnknown
	}
	text, ok := fields[0].(string)
	if !ok || len(text) > 32 {
		return nil, ErrFanoutBeginUnknown
	}
	code, err := ParseFanoutBeginCode(text)
	if err != nil || code == FanoutBeginRootRejected {
		return nil, ErrFanoutBeginUnknown
	}
	if code != FanoutBeginOK && code != FanoutBeginAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutBeginUnknown
		}
		return &FanoutBeginResult{description: &FanoutBeginResultDescription{Code: code}}, ErrFanoutBeginRejected
	}
	view, err := fanoutBeginTimes(raw, text, deadline, duration)
	if err != nil {
		return nil, ErrFanoutBeginUnknown
	}
	view.Code = code
	return &FanoutBeginResult{description: &view}, nil
}

// fanoutBeginTimes 业务作用：只接受规范正精确时刻及原截止，防止跨槽回执重新提供完整创建预算。
// 参数说明：
// - raw：单次证明或桶回执。
// - expected：本阶段允许的精确成功线名。
// - deadline：原普通根截止，必须逐值相同。
// - duration：原总创建预算，用于限制剩余时段。
// 返回：完整时刻；形状、数值、因果或预算不成立整体拒绝，不保留部分数字。
func fanoutBeginTimes(raw any, expected string, deadline, duration int64) (FanoutBeginResultDescription, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) != 3 || fields[0] != expected {
		return FanoutBeginResultDescription{}, ErrWireValue
	}
	var numbers [2]int64
	for index, field := range fields[1:] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return FanoutBeginResultDescription{}, ErrWireValue
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 {
			return FanoutBeginResultDescription{}, ErrWireValue
		}
		numbers[index] = value
	}
	if numbers[1] != deadline || numbers[0] >= deadline || duration <= 0 || deadline-numbers[0] > duration {
		return FanoutBeginResultDescription{}, ErrWireValue
	}
	return FanoutBeginResultDescription{
		RedisNow:         numbers[0],
		CreateDeadlineAt: deadline,
	}, nil
}
