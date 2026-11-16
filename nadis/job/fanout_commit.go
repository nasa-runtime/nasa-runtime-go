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
	ErrFanoutCommitRejected     = errors.New("nadis/job: fanout commit refused")
	ErrFanoutCommitVerification = errors.New("nadis/job: fanout commit root verification unavailable")
	ErrFanoutCommitUnknown      = errors.New("nadis/job: fanout commit outcome unknown")
)

//go:embed lua/commit_fanout.lua
var commitFanoutScript string

// CommitFanout 业务作用：在原创建窗口内复验完整计划和所有实际分片，以事件、watch及最后提交状态共同确认整批发布。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的共同预算，不为跨槽证明、提交或日志重新计时。
// - request：本profile原私有来源与完整运行参数产生的整个分片计划提交请求。
// 返回：完整提交或原证据采用；根证明不可用不发送桶提交，确定拒绝不交付成功材料，提交发送后异常整体Unknown。不自动补事件、重发、完成普通根、通知、投递或执行业务。
func (p *RuntimeProfile) CommitFanout(ctx context.Context, request *FanoutCommitRequest) (result *FanoutCommitResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil {
		return nil, ErrFanoutCommitRequest
	}
	r := request.state
	b := r.plan.batches[0].begun
	if b.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config || b.config != s.description.Config {
		return nil, ErrFanoutCommitRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	proofKeys, proofArgs, err := s.fanoutRootPreparePlan(b.prepared)
	if err != nil {
		return nil, ErrFanoutCommitRequest
	}
	deadline := r.description.PreparedDeadlineAt
	rootDigest := proofArgs[17].(string)
	proofArgs = append(proofArgs, strconv.FormatInt(deadline, 10))
	keys, args := s.fanoutCommitPlan(r, rootDigest)
	// 借用I/O前冻结原来源、请求与完整材料，外部wrapper改写不能把当前提交重定向到另一计划。
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutCommit(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCommit(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCommitVerification
			if sent {
				err = ErrFanoutCommitUnknown
			}
		}
		if sent {
			// 提交可能已经部分发布，先保留独立任务未决并关闭节点准入，再输出可能阻塞的诊断。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutCommit(result, err)
	}()
	s.recoverFanoutCommitCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	started := time.Now()
	// 历史分片ACK不能替代普通根当前创建等待，跨槽只读复验不提供事务保证或新的创建窗口。
	raw, commandErr := s.layout.source.client.Eval(ctx, verifyFanoutBeginScript, proofKeys, proofArgs...).Result()
	if commandErr != nil {
		completed = true
		return nil, ErrFanoutCommitVerification
	}
	proof, refusal, proofErr := parseFanoutBeginProof(raw, deadline, r.config.FanoutCreateTimeoutMillis)
	if proofErr != nil {
		completed = true
		if refusal == nil || refusal.description == nil {
			return nil, ErrFanoutCommitVerification
		}
		code := FanoutCommitRootRejected
		if refusal.description.Code == FanoutBeginDeadlineExpired {
			code = FanoutCommitDeadlineExpired
		}
		return &FanoutCommitResult{
			description: &FanoutCommitResultDescription{
				Code:            code,
				RootRefusalCode: refusal.description.RootRefusalCode,
			},
			rootProof: true,
		}, ErrFanoutCommitRejected
	}
	usable := proof.CreateDeadlineAt - proof.RedisNow - r.config.RenewRTTAllowanceMillis - r.config.ClockDriftAllowanceMillis
	if usable <= 0 || time.Since(started) >= time.Duration(usable)*time.Millisecond {
		completed = true
		return &FanoutCommitResult{
			description: &FanoutCommitResultDescription{Code: FanoutCommitDeadlineExpired},
			rootProof:   true,
		}, ErrFanoutCommitRejected
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err = layoutCallContext(rpc); err != nil {
		completed = true
		return nil, err
	}
	// 所有实际分片、账本与发布坐标在同槽复验，COMMITTED最后开放；发送后不推断Lua失败已经回滚。
	sent = true
	raw, commandErr = s.layout.source.client.Eval(rpc, commitFanoutScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutCommitUnknown
	} else {
		result, err = parseFanoutCommitReply(raw, deadline, r.config.FanoutCreateTimeoutMillis)
		if err == nil {
			// 完整确认只保原普通根关联及提交证据，回执不继续持有全部分片正文，也不能从公开描述重建私有确认。
			result.committed = &fanoutCommitConfirmation{
				begun:        b,
				config:       r.config,
				request:      r.description,
				intentDigest: args[1].(string),
			}
		}
	}
	completed = true
	return result, err
}

// fanoutCommitPlan 业务作用：把完整原分片及批次证据绑定到一次同槽提交，不能仅按总计数开放整批。
// 参数说明：
// - request：已经核对来源及完整运行参数的原整个计划。
// - rootDigest：同一原普通根准备请求的完整摘要。
// 返回：原三键后追加所有原分片键；原单参数后追加可信摘要、预算、Begin合同、各批摘要与全量十五字段，不访问Redis。
func (s *runtimeProfileState) fanoutCommitPlan(request *fanoutCommitRequestState, rootDigest string) ([]string, []any) {
	v := request.description
	begun := request.plan.batches[0].begun
	begin := s.fanoutBeginArguments(begun, rootDigest)
	parts := []string{"fanout_commit", v.PlanDigest, strconv.FormatInt(v.PreparedDeadlineAt, 10), begin[17].(string), rootDigest}
	parts = append(parts, v.Keys[:]...)
	parts = append(parts, v.Arguments[:]...)
	digest := framedJobDigest(parts...)
	keys := append([]string{}, v.Keys[:]...)
	args := []any{
		v.Arguments[0],
		hex.EncodeToString(digest[:]),
		v.PlanDigest,
		begin[17],
		rootDigest,
		strconv.FormatInt(v.PreparedDeadlineAt, 10),
		strconv.FormatInt(int64(v.ShardTotal), 10),
		strconv.FormatInt(int64(v.BatchSize), 10),
		strconv.FormatInt(int64(v.BatchCount), 10),
		strconv.FormatInt(v.PayloadBytes, 10),
		strconv.FormatInt(int64(request.config.MaxParameterBytes), 10),
		strconv.FormatInt(int64(request.config.FanoutMaxTotalParameterBytes), 10),
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
	}
	for _, value := range begun.description.Arguments {
		args = append(args, value)
	}
	for _, batch := range request.plan.batches {
		args = append(args, fanoutAddShardsBatchDigest(batch))
	}
	for _, batch := range request.plan.batches {
		keys = append(keys, batch.description.Keys[1:]...)
		for _, value := range batch.description.Arguments[4:] {
			args = append(args, value)
		}
	}
	return keys, args
}

// parseFanoutCommitReply 业务作用：整体核对提交时刻和同一完成事件，畸形或部分确认不能开放业务。
// 参数说明：
// - raw：一次真实提交命令的完整响应，不调用任意对象方法。
// - deadline：原普通根确认保留的创建截止。
// - duration：原创建总预算，回执不得取得新窗口。
// 返回：完整成功或单项确定拒绝；坏形状、矛盾时刻或非法事件ID整体Unknown，不重发或补证据。
func parseFanoutCommitReply(raw any, deadline, duration int64) (*FanoutCommitResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return nil, ErrFanoutCommitUnknown
	}
	text, ok := fields[0].(string)
	if !ok || len(text) > 32 {
		return nil, ErrFanoutCommitUnknown
	}
	code, err := ParseFanoutCommitCode(text)
	if err != nil || code == FanoutCommitRootRejected {
		return nil, ErrFanoutCommitUnknown
	}
	if code != FanoutCommitOK && code != FanoutCommitAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutCommitUnknown
		}
		return &FanoutCommitResult{description: &FanoutCommitResultDescription{Code: code}}, ErrFanoutCommitRejected
	}
	if len(fields) != 4 {
		return nil, ErrFanoutCommitUnknown
	}
	var values [2]int64
	for index, field := range fields[1:3] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutCommitUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCommitUnknown
		}
		values[index] = value
	}
	id, ok := fields[3].(string)
	if !ok || !manualFireStreamID(id) || values[0] <= 0 || values[1] <= 0 || values[1] > values[0] || deadline <= values[0] || deadline > MaxPersistentInteger || deadline-values[0] > duration || code == FanoutCommitOK && values[1] != values[0] {
		return nil, ErrFanoutCommitUnknown
	}
	return &FanoutCommitResult{description: &FanoutCommitResultDescription{
		Code:         code,
		RedisNow:     values[0],
		CommittedAt:  values[1],
		CompletionID: id,
	}}, nil
}
