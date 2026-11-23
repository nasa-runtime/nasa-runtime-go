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
	ErrFanoutRootWaitingRejected     = errors.New("nadis/job: fanout ordinary root waiting refused")
	ErrFanoutRootWaitingVerification = errors.New("nadis/job: fanout committed bucket verification unavailable")
	ErrFanoutRootWaitingUnknown      = errors.New("nadis/job: fanout ordinary root waiting outcome unknown")
)

//go:embed lua/verify_fanout_root_waiting.lua
var verifyFanoutRootWaitingScript string

//go:embed lua/mark_fanout_root_waiting.lua
var markFanoutRootWaitingScript string

// MarkFanoutRootWaiting 业务作用：只在原桶提交证据仍完整且普通根控制门禁成立时，将根转入固定截止的子任务等待态。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的共同预算，不为证明、转换或日志重新计时。
// - request：本profile同私有来源及完整配置、由真实提交确认派生的冻结等待请求。
// 返回：完整等待转换或零写采用；桶证明不可用不发送根命令，确定拒绝不交付等待确认，根发送后异常整体Unknown。不补半写、重发、释放串行槽、发布普通终态、取消桶或投递业务。
func (p *RuntimeProfile) MarkFanoutRootWaiting(ctx context.Context, request *FanoutRootWaitingRequest) (result *FanoutRootWaitingResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil {
		return nil, ErrFanoutRootWaitingRequest
	}
	r := request.state
	c := r.committed
	if c.begun.prepared.declaration.keyspace != s.layout.keyspace || c.config != s.description.Config || c.begun.config != s.description.Config {
		return nil, ErrFanoutRootWaitingRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	proofKeys, proofArgs, keys, args, err := s.fanoutRootWaitingPlan(r)
	if err != nil {
		return nil, ErrFanoutRootWaitingRequest
	}
	// 所有借用动作都沿入口冻结的原来源，外部wrapper改写不能替换根、桶或原提交证据。
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutRootWaiting(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutRootWaiting(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutRootWaitingVerification
			if sent {
				err = ErrFanoutRootWaitingUnknown
			}
		}
		if sent {
			// 根等待可能已部分发布，先保留节点独立任务未决并关闭准入，再执行可能阻塞的诊断。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutRootWaiting(result, err)
	}()
	s.recoverFanoutRootWaitingCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	started := time.Now()
	// 提交回执是历史事实，转换前仍须只读复验桶控制初态、同一事件及完整保留窗口，不能把旧ACK当当前投递许可。
	raw, commandErr := s.layout.source.client.Eval(ctx, verifyFanoutRootWaitingScript, proofKeys, proofArgs...).Result()
	if commandErr != nil {
		completed = true
		return nil, ErrFanoutRootWaitingVerification
	}
	proof, refusal, proofErr := parseFanoutRootWaitingProof(raw, r.description.WaitDeadlineAt, c.config.FanoutMaxWaitMillis)
	if proofErr != nil {
		completed = true
		return refusal, proofErr
	}
	usable := proof.CreateDeadlineAt - proof.RedisNow - c.config.RenewRTTAllowanceMillis - c.config.ClockDriftAllowanceMillis
	if usable <= 0 || time.Since(started) >= time.Duration(usable)*time.Millisecond {
		completed = true
		return &FanoutRootWaitingResult{
			description: &FanoutRootWaitingResultDescription{Code: FanoutRootWaitingDeadlineExpired},
			bucketProof: true,
		}, ErrFanoutRootWaitingRejected
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err = layoutCallContext(rpc); err != nil {
		completed = true
		return nil, err
	}
	// 普通根同槽复验原准备、控制令牌、删除取消和索引；跨槽证明不提供事务保证，等待态必须最后发布。
	sent = true
	raw, commandErr = s.layout.source.client.Eval(rpc, markFanoutRootWaitingScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutRootWaitingUnknown
	} else {
		result, err = parseFanoutRootWaitingReply(raw, r.description.WaitDeadlineAt, c.config.FanoutMaxWaitMillis, c.config.ClockDriftAllowanceMillis)
		if err == nil {
			result.waiting = r
		}
	}
	completed = true
	return result, err
}

// fanoutRootWaitingPlan 业务作用：让桶只读证明和普通根转换共享原提交、准备及固定截止，禁止按任意身份或重新计时回填。
// 参数说明：
// - request：已核对私有来源及完整运行参数的冻结等待材料。
// 返回：桶原三键及全部初态分片、三十二参数与原分配证明；普通根原六键加定义/fence/lease及原十一参数后的可信门禁。不读写Redis，任何派生失败整体拒绝。
func (s *runtimeProfileState) fanoutRootWaitingPlan(request *fanoutRootWaitingRequestState) ([]string, []any, []string, []any, error) {
	v, c := request.description, request.committed
	preparedKeys, preparedArgs, err := s.fanoutRootPreparePlan(c.begun.prepared)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	rootDigest := preparedArgs[17].(string)
	begin := s.fanoutBeginArguments(c.begun, rootDigest)
	proofKeys := append([]string{}, c.request.Keys[:]...)
	k := &Keyspace{state: c.begun.prepared.declaration.keyspace}
	for index := int64(0); index < int64(c.request.ShardTotal); index++ {
		key, err := k.FanoutShard(v.FanoutID, index)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		proofKeys = append(proofKeys, key)
	}
	proofArgs := s.fanoutRootWaitingBucketArguments(c.begun.description, v, begin[17].(string), rootDigest,
		c.request.BatchSize, c.request.BatchCount, c.request.PayloadBytes)
	for index, member := range c.begun.prepared.snapshot.description.Members {
		execution, err := k.ExecutionKey(v.FanoutID, int64(index))
		if err != nil {
			return nil, nil, nil, nil, err
		}
		proofArgs = append(proofArgs,
			strconv.Itoa(index),
			execution,
			member.NodeIdentity,
			member.StartupID,
			strconv.FormatInt(member.HeartbeatRevision, 10),
			c.begun.prepared.description.ExecutorID,
		)
	}
	keys := append([]string{}, v.Keys[:]...)
	keys = append(keys, preparedKeys[3], preparedKeys[5], preparedKeys[1])
	args := make([]any, 0, 37)
	for _, value := range s.fanoutRootWaitingArguments(v, rootDigest) {
		args = append(args, value)
	}
	args = append(args, preparedArgs...)
	args = append(args, strconv.FormatInt(c.config.ClockDriftAllowanceMillis, 10))
	return proofKeys, proofArgs, keys, args, nil
}

// fanoutRootWaitingBucketArguments 业务作用：使原转换和接续处理在同一个桶验证脚本中检查同一提交材料。
// 参数说明：
// - begin：原开始合同和冻结快照的有序参数。
// - waiting：原提交时刻、事件和固定等待截止。
// - beginDigest：原开始意图摘要。
// - prepareDigest：原普通根准备摘要。
// - batchSize：创建时冻结的单批分片上限。
// - batchCount：原创建批次数。
// - payloadBytes：原全计划的分片正文总字节数。
// 返回：完整同槽证明的固定参数头，随后按物理顺序附带分片证据。
func (s *runtimeProfileState) fanoutRootWaitingBucketArguments(begin FanoutBeginRequestDescription, waiting FanoutRootWaitingRequestDescription,
	beginDigest, prepareDigest string, batchSize, batchCount int32, payloadBytes int64,
) []any {
	args := []any{
		begin.FanoutID,
		waiting.CommitIntentDigest,
		waiting.PlanDigest,
		beginDigest,
		prepareDigest,
		strconv.FormatInt(waiting.CommittedAt, 10),
		waiting.CompletionID,
		strconv.FormatInt(waiting.PreparedDeadlineAt, 10),
		strconv.FormatInt(waiting.WaitDeadlineAt, 10),
		strconv.FormatInt(int64(batchSize), 10),
		strconv.FormatInt(int64(batchCount), 10),
		strconv.FormatInt(int64(begin.ShardTotal), 10),
		strconv.FormatInt(payloadBytes, 10),
	}
	for _, value := range begin.Arguments {
		args = append(args, value)
	}
	return append(args, strconv.FormatInt(int64(s.description.Config.MaxParameterBytes), 10),
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10))
}

// fanoutRootWaitingArguments 业务作用：冻结原普通根等待和提交关联参数，供初次转换及只读接续使用。
// 参数说明：
// - v：原等待请求与提交时刻锚定的截止。
// - rootDigest：原普通根准备摘要。
// 返回：共同十一参数及固定等待关联的七参数，过程不读取 Redis。
func (s *runtimeProfileState) fanoutRootWaitingArguments(v FanoutRootWaitingRequestDescription, rootDigest string) [18]string {
	parts := []string{"fanout_root_waiting", v.CommitIntentDigest, v.PlanDigest, strconv.FormatInt(v.CommittedAt, 10), v.CompletionID,
		strconv.FormatInt(v.PreparedDeadlineAt, 10), strconv.FormatInt(v.WaitDeadlineAt, 10), rootDigest,
		s.layout.description.Fingerprint, s.description.Fingerprint}
	parts = append(parts, v.Keys[:]...)
	parts = append(parts, v.Arguments[:]...)
	digest := framedJobDigest(parts...)
	var result [18]string
	copy(result[:], v.Arguments[:])
	result[11] = hex.EncodeToString(digest[:])
	result[12] = strconv.FormatInt(v.WaitDeadlineAt, 10)
	result[13] = strconv.FormatInt(v.CommittedAt, 10)
	result[14] = v.CompletionID
	result[15] = v.CommitIntentDigest
	result[16] = v.PlanDigest
	result[17] = strconv.FormatInt(v.PreparedDeadlineAt, 10)
	return result
}

// parseFanoutRootWaitingProof 业务作用：只接受当前完整桶提交及原最大等待证明，读取失败不能发送普通根转换。
// 参数说明：
// - raw：只读桶脚本完整响应，不调用任意对象方法。
// - deadline：原提交时刻固定的最大等待截止。
// - duration：原最大等待预算，不从采用时刻起算。
// 返回：当前证明或固定桶拒绝；未知形状整体Verification，不虚构根已发送或新的未决发布。
func parseFanoutRootWaitingProof(raw any, deadline, duration int64) (FanoutBeginResultDescription, *FanoutRootWaitingResult, error) {
	if fields, ok := raw.([]any); ok && len(fields) == 1 {
		if text, ok := fields[0].(string); ok && len(text) <= 32 {
			if code, err := ParseFanoutCommitCode(text); err == nil && code >= FanoutCommitStateMismatch {
				return FanoutBeginResultDescription{}, &FanoutRootWaitingResult{
					description: &FanoutRootWaitingResultDescription{
						Code:              FanoutRootWaitingBucketRejected,
						BucketRefusalCode: code,
					},
					bucketProof: true,
				}, ErrFanoutRootWaitingRejected
			}
		}
	}
	proof, err := fanoutBeginTimes(raw, "OK", deadline, duration)
	if err != nil {
		return FanoutBeginResultDescription{}, nil, ErrFanoutRootWaitingVerification
	}
	return proof, nil, nil
}

// parseFanoutRootWaitingReply 业务作用：整体解释普通根等待状态、固定截止和当前时刻，半回执不能开放投递。
// 参数说明：
// - raw：一次真实普通根命令的完整响应。
// - deadline：原提交时刻锚定的唯一等待截止。
// - duration：原最大等待预算。
// - drift：不同Redis时钟之间允许的有限差值，不延长固定截止。
// 返回：完整等待确认或单项确定拒绝；畸形、歧义或矛盾字段整体Unknown，不补索引或重发。
func parseFanoutRootWaitingReply(raw any, deadline, duration, drift int64) (*FanoutRootWaitingResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 5 {
		return nil, ErrFanoutRootWaitingUnknown
	}
	text, ok := fields[0].(string)
	if !ok || len(text) > 32 {
		return nil, ErrFanoutRootWaitingUnknown
	}
	code, err := ParseFanoutRootWaitingCode(text)
	if err != nil || code == FanoutRootWaitingBucketRejected {
		return nil, ErrFanoutRootWaitingUnknown
	}
	if code != FanoutRootWaitingOK && code != FanoutRootWaitingAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutRootWaitingUnknown
		}
		return &FanoutRootWaitingResult{description: &FanoutRootWaitingResultDescription{Code: code}}, ErrFanoutRootWaitingRejected
	}
	if len(fields) != 5 || fields[1] != "WAITING_CHILDREN" || fields[3] != "-1" {
		return nil, ErrFanoutRootWaitingUnknown
	}
	var values [2]int64
	for index, field := range []any{fields[2], fields[4]} {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutRootWaitingUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutRootWaitingUnknown
		}
		values[index] = value
	}
	if values[0] != deadline || values[1] <= 0 || values[1] >= deadline || deadline-values[1] > duration+drift {
		return nil, ErrFanoutRootWaitingUnknown
	}
	return &FanoutRootWaitingResult{description: &FanoutRootWaitingResultDescription{
		Code:           code,
		State:          StateWaitingChildren,
		WaitDeadlineAt: deadline,
		RedisNow:       values[1],
	}}, nil
}
