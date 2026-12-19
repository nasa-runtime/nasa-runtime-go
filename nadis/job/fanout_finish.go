package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"strings"
)

var (
	ErrFanoutFinishClosed       = errors.New("nadis/job: fanout completion admission closed")
	ErrFanoutFinishVerification = errors.New("nadis/job: fanout completion verification unavailable")
	ErrFanoutFinishRejected     = errors.New("nadis/job: fanout completion refused")
	ErrFanoutFinishUnknown      = errors.New("nadis/job: fanout completion outcome unknown")
)

//go:embed lua/finish_fanout_shard.lua
var finishFanoutShardTemplate string

var finishFanoutShardScript = strings.Replace(finishFanoutShardTemplate, "-- PENDING_REASSIGNMENT", verifyPendingFanoutReassignmentScript, 1)

//go:embed lua/read_fanout_finish_identity.lua
var readFanoutFinishIdentityScript string

// Finish 业务作用：为原本地Worker持有的当前分片提交一次结果，并在同槽完整物理计数成立时发布桶最终结果。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用，Active覆盖真实调用及日志退出，已借用Source不会在I/O、解释或诊断结束前归还。
// - request：同私有来源、完整配置与精确原声明冻结的八键十四参数完成意图。
// 返回：完整分片下一状态与Redis时刻，或带Code的确定拒绝；发送后不明确结局先保护并独立留账。不重放、补写、调用Handler、清除原Unknown或完成普通根，宿主须先结束业务副作用。
func (c *FanoutHandlerCatalog) Finish(ctx context.Context, request *FanoutFinishRequest) (result *FanoutFinishResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	c = &FanoutHandlerCatalog{state: c.state}
	if _, bindErr := c.ResolveFinishRequest(request); bindErr != nil {
		return nil, ErrFanoutFinishRequest
	}
	r := request.state
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := c.state.profile
	control := &c.state.finish
	control.mu.Lock()
	control.active++
	control.mu.Unlock()
	// 确定拒绝也可能阻塞在诊断，控制责任从有效请求进入起持续到真实日志退出。
	defer func() {
		control.mu.Lock()
		control.active--
		control.mu.Unlock()
	}()
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		c.state.observeFanoutFinish(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消只结束等待意图，真实命令及最终诊断退出前不能归还仍可能发布结果与计数的来源责任。
	defer func() {
		<-s.layout.source.slots
	}()
	control.mu.Lock()
	if control.stopped {
		control.mu.Unlock()
		c.state.observeFanoutFinish(nil, ErrFanoutFinishClosed)
		return nil, ErrFanoutFinishClosed
	}
	control.mu.Unlock()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutFinishVerification
			if sent {
				err = ErrFanoutFinishUnknown
			}
		}
		// 结果、索引或根计数可能已发布，未知必须在诊断之前关闭新准入并保存独立责任。
		if sent && err == ErrFanoutFinishUnknown {
			c.state.protectFanoutFinishUnknown(ctx, r)
		}
		c.state.observeFanoutFinish(result, err)
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 先证明当前记录仍属于原普通根attempt，再把本次观察交给最终同槽复验，读取后不能换根。
	rootAttempt, refusal, identityErr := s.readFanoutFinishRootIdentity(ctx, r)
	if identityErr != nil {
		completed = true
		return refusal, identityErr
	}
	keys, args, err := s.fanoutFinishPacket(r, rootAttempt)
	if err != nil {
		completed = true
		return nil, err
	}
	script, keys, args := nativeClaimPacket(finishFanoutShardScript, keys, args, r.origin.native)
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	control.mu.Lock()
	closed := control.stopped
	if !closed {
		sent = true
	}
	control.mu.Unlock()
	// 未取得发送授权时停止；已经授权的调用保留真实退出及未知账，不能沿停止分支假装未发出。
	if closed {
		completed = true
		return nil, ErrFanoutFinishClosed
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutFinishUnknown
	} else {
		result, err = parseFanoutFinishReply(raw, r.description)
	}
	completed = true
	return result, err
}

// readFanoutFinishRootIdentity 业务作用：在原来源额度内读取最小根身份并复算批次ID，损坏或被换根的记录不能承接当前分片结果。
// 参数说明：
// - ctx：原总调用期限，读取与最终完成共享同一真实Source责任。
// - request：本catalog私有来源冻结的FID、普通根和来源身份。
// 返回：当前正int32根attempt；确定不一致交付封闭拒绝，读取异常或畸形回复为Verification，不生成写入Unknown。
func (s *runtimeProfileState) readFanoutFinishRootIdentity(ctx context.Context, request *fanoutFinishRequestState) (int64, *FanoutFinishResult, error) {
	if err := layoutCallContext(ctx); err != nil {
		return 0, nil, err
	}
	d := request.description
	raw, err := s.layout.source.client.Eval(ctx, readFanoutFinishIdentityScript, []string{d.Keys[4]}, d.FanoutID, d.RootRunID, d.Qualifier).Result()
	if err != nil {
		return 0, nil, ErrFanoutFinishVerification
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 2 {
		return 0, nil, ErrFanoutFinishVerification
	}
	code, ok := fields[0].(string)
	if !ok {
		return 0, nil, ErrFanoutFinishVerification
	}
	if code != "OK" {
		if len(fields) == 1 && (code == "LIMIT" || code == "IDENTITY_MISMATCH" || code == "STORAGE_MISMATCH") {
			return 0, &FanoutFinishResult{description: FanoutFinishResultDescription{Code: code}}, ErrFanoutFinishRejected
		}
		return 0, nil, ErrFanoutFinishVerification
	}
	if len(fields) != 2 {
		return 0, nil, ErrFanoutFinishVerification
	}
	text, ok := fields[1].(string)
	if !ok || len(text) == 0 || len(text) > 10 {
		return 0, nil, ErrFanoutFinishVerification
	}
	attempt, err := runRecordInteger(text)
	if err != nil || attempt <= 0 || attempt > 2147483647 || strconv.FormatInt(attempt, 10) != text {
		return 0, nil, ErrFanoutFinishVerification
	}
	expected, err := FanoutID(d.RootRunID, attempt)
	if err != nil || expected != d.FanoutID {
		return 0, &FanoutFinishResult{description: FanoutFinishResultDescription{Code: "IDENTITY_MISMATCH"}}, ErrFanoutFinishRejected
	}
	return attempt, nil, nil
}

const maxFanoutFinishPacketControlBytes = 2 * 1024 * 1024

// fanoutFinishPacket 业务作用：保留共同完成合同，并显式加入所有原序物理成员与当前控制，使根计数不依赖裸聚合数字。
// 参数说明：
// - request：已经通过本catalog精确绑定的不可变完成请求，结果摘要已有独立预算。
// - rootAttempt：同次只读观察且已复算原FanoutID的普通根attempt。
// 返回：原八键后追加全部原序Shard及三十五参数，控制最多2MiB；不读取Redis、业务参数或历史结果摘要。
func (s *runtimeProfileState) fanoutFinishPacket(request *fanoutFinishRequestState, rootAttempt int64) ([]string, []any, error) {
	d := request.description
	cfg := request.origin.config
	if d.ShardTotal <= 0 || d.ShardTotal > MaxSnapshotMembers || d.ShardTotal > cfg.FanoutMaxMembers ||
		d.Seq < 0 || d.Seq >= int64(d.ShardTotal) || rootAttempt <= 0 || rootAttempt > 2147483647 {
		return nil, nil, ErrFanoutFinishRequest
	}
	k := &Keyspace{state: s.layout.keyspace}
	codec, err := d.WireCodec.WireName()
	if err != nil {
		return nil, nil, ErrFanoutFinishRequest
	}
	keys := make([]string, 0, 8+int(d.ShardTotal))
	keys = append(keys, d.Keys[:]...)
	for seq := int64(0); seq < int64(d.ShardTotal); seq++ {
		key, err := k.FanoutShard(d.FanoutID, seq)
		if err != nil {
			return nil, nil, ErrFanoutFinishRequest
		}
		keys = append(keys, key)
	}
	limit := int64(cfg.MaxResultSummaryBytes)
	if limit > MaxRunFinishInputBytes {
		limit = MaxRunFinishInputBytes
	}
	args := make([]any, 0, 35)
	for _, value := range d.Arguments {
		args = append(args, value)
	}
	args = append(args,
		d.Qualifier,
		strconv.FormatInt(int64(d.ProtocolVersion), 10),
		d.RootRunID,
		d.SnapshotID,
		strconv.FormatInt(d.ContractRevision, 10),
		d.SchemaID,
		codec,
		strconv.FormatInt(int64(d.AssignmentCount), 10),
		strconv.FormatInt(int64(d.Attempt), 10),
		d.TargetNodeIdentity,
		d.TargetStartupID,
		strconv.FormatInt(int64(d.ShardTotal), 10),
		strconv.FormatInt(cfg.LeaseMillis, 10),
		strconv.FormatInt(cfg.FanoutMaxWaitMillis, 10),
		strconv.FormatInt(limit, 10),
		strconv.FormatInt(int64(cfg.FanoutDeliveryBatchSize), 10),
		strconv.FormatInt(int64(cfg.MaxParameterBytes), 10),
		strconv.FormatInt(cfg.MinScanIntervalMillis, 10),
		strconv.FormatInt(cfg.CompletionMaxLen, 10),
		d.Namespace,
		strconv.FormatInt(rootAttempt, 10),
	)
	size := 0
	for _, key := range keys {
		size += len(key)
	}
	for index, value := range args {
		if index != 5 {
			size += len(value.(string))
		}
	}
	if size > maxFanoutFinishPacketControlBytes {
		return nil, nil, ErrFanoutFinishRequest
	}
	return keys, args, nil
}

// protectFanoutFinishUnknown 业务作用：在诊断之前保留可能已推进结果、索引或根计数的完成责任，并永久关闭新的完成与业务领取。
// 参数说明：
// - ctx：原实际调用的节点责任上下文，取消不抹去未决归属。
// - request：本次已授权发送的原冻结assignment、token及结果意图。
// 返回：无；不回滚、补账、重发或清除原接收和领取未决，状态锁不跨日志。
func (s *fanoutHandlerCatalogState) protectFanoutFinishUnknown(ctx context.Context, request *fanoutFinishRequestState) {
	common, control := &s.accept, &s.finish
	common.mu.Lock()
	control.mu.Lock()
	// 后部索引可能尚未发布，先共同关门再留独立账，任何日志阻塞都不能让原请求被再次发送。
	common.stopped, control.stopped = true, true
	if control.unsettled == nil {
		control.unsettled = make(map[fanoutFinishPendingKey]FanoutFinishPendingDescription)
	}
	d := request.description
	key := fanoutFinishPendingKey{
		fanoutID: d.FanoutID,
		seq:      d.Seq,
		epoch:    d.AssignmentEpoch,
		token:    d.AttemptToken,
		intent:   d.IntentDigest,
	}
	if _, exists := control.unsettled[key]; !exists {
		control.unsettled[key] = FanoutFinishPendingDescription{
			FanoutID:            d.FanoutID,
			RootRunID:           d.RootRunID,
			SnapshotID:          d.SnapshotID,
			Seq:                 d.Seq,
			AssignmentEpoch:     d.AssignmentEpoch,
			Attempt:             d.Attempt,
			AttemptToken:        d.AttemptToken,
			WorkerName:          d.WorkerName,
			RequestIntentDigest: d.IntentDigest,
		}
	}
	control.mu.Unlock()
	common.mu.Unlock()
	protectFanoutHandlerUnsettled(ctx, true)
	protectOrdinaryUnknown(ctx, ErrFanoutFinishUnknown)
}
