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
	ErrFanoutAddShardsRejected     = errors.New("nadis/job: fanout shard publication refused")
	ErrFanoutAddShardsVerification = errors.New("nadis/job: fanout shard root verification unavailable")
	ErrFanoutAddShardsUnknown      = errors.New("nadis/job: fanout shard publication outcome unknown")
)

//go:embed lua/add_fanout_shards.lua
var addFanoutShardsScript string

// AddFanoutShards 业务作用：在原创建窗口内发布一个完整冻结计划的固定批次，以全部分片与根批次证据共同确认计数。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的本批总预算，不为根证明、网络或日志重新计时。
// - batch：本profile原私有来源及完整运行参数产生的固定批次，必须沿已确认Begin及原完整参数计划派生。
// 返回：本批全部新增或已确认采用及根累计计数；确定拒绝计数为零，根证明失败不发分片，分片发送后异常整体Unknown。不自动推进下一批、重发、补计数、提交或投递；宿主遇拒绝或未知须保前序ACK及未决责任。
func (p *RuntimeProfile) AddFanoutShards(ctx context.Context, batch *FanoutAddShardsBatch) (result *FanoutAddShardsResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if batch == nil || batch.state == nil {
		return nil, ErrFanoutAddShardsRequest
	}
	b := batch.state
	if b.begun.prepared.declaration.keyspace != s.layout.keyspace || b.config != s.description.Config || b.begun.config != s.description.Config {
		return nil, ErrFanoutAddShardsRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	proofKeys, proofArgs, err := s.fanoutRootPreparePlan(b.begun.prepared)
	if err != nil {
		return nil, ErrFanoutAddShardsRequest
	}
	deadline := b.description.PreparedDeadlineAt
	rootDigest := proofArgs[17].(string)
	proofArgs = append(proofArgs, strconv.FormatInt(deadline, 10))
	keys, args := s.fanoutAddShardsPlan(b, rootDigest)
	// 证明与写入始终借用入口冻结的原来源，外部回调改写公开wrapper不能改绑当前参数计划。
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutAddShards(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutAddShards(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutAddShardsVerification
			if sent {
				err = ErrFanoutAddShardsUnknown
			}
		}
		if sent {
			// 分片与批次计数可能已经部分发布，先保留节点任务未决再诊断，元数据注销不能消除此账本。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutAddShards(result, err)
	}()
	s.recoverFanoutAddShardsCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	started := time.Now()
	// 根已移交而不再持普通租约，发布前须只读复验原创建等待，历史Begin回执不能单独提供当前写入依据。
	raw, commandErr := s.layout.source.client.Eval(ctx, verifyFanoutBeginScript, proofKeys, proofArgs...).Result()
	if commandErr != nil {
		completed = true
		return nil, ErrFanoutAddShardsVerification
	}
	proof, refusal, proofErr := parseFanoutBeginProof(raw, deadline, b.config.FanoutCreateTimeoutMillis)
	if proofErr != nil {
		completed = true
		if refusal == nil || refusal.description == nil {
			return nil, ErrFanoutAddShardsVerification
		}
		v := refusal.description
		code := FanoutAddShardsRootRejected
		if v.Code == FanoutBeginDeadlineExpired {
			code = FanoutAddShardsDeadlineExpired
		}
		return &FanoutAddShardsResult{
			description: &FanoutAddShardsResultDescription{
				Code:            code,
				RootRefusalCode: v.RootRefusalCode,
			},
			rootProof: true,
		}, ErrFanoutAddShardsRejected
	}
	usable := proof.CreateDeadlineAt - proof.RedisNow - b.config.RenewRTTAllowanceMillis - b.config.ClockDriftAllowanceMillis
	if usable <= 0 || time.Since(started) >= time.Duration(usable)*time.Millisecond {
		completed = true
		return &FanoutAddShardsResult{
			description: &FanoutAddShardsResultDescription{Code: FanoutAddShardsDeadlineExpired},
			rootProof:   true,
		}, ErrFanoutAddShardsRejected
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err = layoutCallContext(rpc); err != nil {
		completed = true
		return nil, err
	}
	// 分片Lua再次核对原截止、完整计划、全部类型及批次证据；根证明不是跨槽事务或分片执行许可。
	sent = true
	raw, commandErr = s.layout.source.client.Eval(rpc, addFanoutShardsScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutAddShardsUnknown
	} else {
		result, err = parseFanoutAddShardsReply(raw, b.description.Count, b.description.ShardTotal)
	}
	completed = true
	return result, err
}

// fanoutAddShardsPlan 业务作用：将原批次参数、完整计划与原创建合同共同绑定为同槽发布门禁。
// 参数说明：
// - batch：已经核对原来源及完整运行参数的固定批次。
// - rootDigest：同一原普通根准备请求派生的完整摘要。
// 返回：原根与分片键后追加watch，原4+15*N参数后追加可信计数、摘要、预算与Begin合同；不读取或发布持久状态。
func (s *runtimeProfileState) fanoutAddShardsPlan(batch *fanoutAddShardsBatchState, rootDigest string) ([]string, []any) {
	v := batch.description
	begin := s.fanoutBeginArguments(batch.begun, rootDigest)
	args := make([]any, 0, len(v.Arguments)+30)
	for _, value := range v.Arguments {
		args = append(args, value)
	}
	batchSize := int64(batch.config.FanoutDeliveryBatchSize)
	args = append(args,
		v.PlanDigest,
		fanoutAddShardsBatchDigest(batch),
		begin[17],
		rootDigest,
		strconv.FormatInt(v.PreparedDeadlineAt, 10),
		strconv.FormatInt(batchSize, 10),
		strconv.FormatInt((int64(v.ShardTotal)-1)/batchSize+1, 10),
		strconv.FormatInt(int64(v.Offset)/batchSize, 10),
		strconv.FormatInt(int64(v.Offset), 10),
		strconv.FormatInt(int64(v.ShardTotal), 10),
		strconv.FormatInt(int64(batch.config.MaxParameterBytes), 10),
		strconv.FormatInt(int64(batch.config.FanoutMaxTotalParameterBytes), 10),
		strconv.FormatInt(batch.payloadBytes, 10),
	)
	for _, value := range batch.begun.description.Arguments {
		args = append(args, value)
	}
	keys := append([]string{}, v.Keys...)
	keys = append(keys, batch.begun.description.Keys[1])
	return keys, args
}

// fanoutAddShardsBatchDigest 业务作用：让分片写入与整批提交使用同一原批次证据，避免只核对数量或改换分批边界。
// 参数说明：
// - batch：原不可变完整计划内的固定批次。
// 返回：绑定完整计划、位置、全部键与共同参数的规范SHA256文本，不访问持久状态。
func fanoutAddShardsBatchDigest(batch *fanoutAddShardsBatchState) string {
	v := batch.description
	parts := []string{"fanout_shard_batch", v.PlanDigest, strconv.FormatInt(int64(v.Offset), 10), strconv.FormatInt(int64(v.Count), 10)}
	parts = append(parts, v.Keys...)
	parts = append(parts, v.Arguments...)
	digest := framedJobDigest(parts...)
	return hex.EncodeToString(digest[:])
}

// parseFanoutAddShardsReply 业务作用：整体核对当前批次新增与根计数，不能用部分回执或重复采用虚构新增。
// 参数说明：
// - raw：一次实际分片命令的完整响应，不调用任意对象方法。
// - count：本批固定数量，首次发布必须恰好全部新增。
// - total：原完整计划总片数，根计数不能超过它。
// 返回：完整OK或单项拒绝；未知形状、非规范整数或矛盾计数整体Unknown，无部分计数，不重发。
func parseFanoutAddShardsReply(raw any, count, total int32) (*FanoutAddShardsResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return nil, ErrFanoutAddShardsUnknown
	}
	text, ok := fields[0].(string)
	if !ok || len(text) > 32 {
		return nil, ErrFanoutAddShardsUnknown
	}
	code, err := ParseFanoutAddShardsCode(text)
	if err != nil || code == FanoutAddShardsRootRejected {
		return nil, ErrFanoutAddShardsUnknown
	}
	if code != FanoutAddShardsOK {
		if len(fields) != 1 {
			return nil, ErrFanoutAddShardsUnknown
		}
		return &FanoutAddShardsResult{description: &FanoutAddShardsResultDescription{Code: code}}, ErrFanoutAddShardsRejected
	}
	if len(fields) != 3 {
		return nil, ErrFanoutAddShardsUnknown
	}
	var values [2]int64
	for index, field := range fields[1:] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutAddShardsUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutAddShardsUnknown
		}
		values[index] = value
	}
	if count <= 0 || total < count || (values[0] != 0 && values[0] != int64(count)) || values[1] < int64(count) || values[1] > int64(total) {
		return nil, ErrFanoutAddShardsUnknown
	}
	return &FanoutAddShardsResult{description: &FanoutAddShardsResultDescription{
		Code:              FanoutAddShardsOK,
		AddedCount:        int32(values[0]),
		CreatedShardCount: int32(values[1]),
	}}, nil
}
