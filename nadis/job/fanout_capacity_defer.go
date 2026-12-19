package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"strings"
)

var (
	ErrFanoutCapacityDeferClosed       = errors.New("nadis/job: fanout capacity deferral admission closed")
	ErrFanoutCapacityDeferVerification = errors.New("nadis/job: fanout capacity deferral verification unavailable")
	ErrFanoutCapacityDeferRejected     = errors.New("nadis/job: fanout capacity deferral refused")
	ErrFanoutCapacityDeferUnknown      = errors.New("nadis/job: fanout capacity deferral outcome unknown")
)

//go:embed lua/defer_fanout_capacity.lua
var deferFanoutCapacityScript string

var deferReassignedFanoutCapacityScript = strings.Replace(deferFanoutCapacityScript, "-- PENDING_REASSIGNMENT", verifyPendingFanoutReassignmentScript, 1)

// DeferForCapacity 业务作用：在本地执行槽不足时显式延后原已接收分片，保留当前目标及连续容量等待起点。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用，真实I/O、解释和日志退出前不归还Source或Active。
// - request：本catalog同私有来源、完整配置及精确原声明形成的CONTINUE容量请求。
// 返回：完整延后时刻、容量超窗证据或确定拒绝。原提示到期、准入关闭或连接池等待超时均可确定未写入；可能已发送的异常关闭新准入并独立留账。本入口不重开容量窗口、不授予执行权。
func (c *FanoutHandlerCatalog) DeferForCapacity(ctx context.Context, request *FanoutCapacityDeferRequest) (result *FanoutCapacityDeferResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	c = &FanoutHandlerCatalog{state: c.state}
	if _, bindErr := c.ResolveCapacityDeferRequest(request); bindErr != nil {
		return nil, ErrFanoutCapacityDeferRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	r := request.state
	s := c.state.profile
	common, control := &c.state.accept, &c.state.capacity
	control.mu.Lock()
	control.active++
	control.mu.Unlock()
	// 关闭或容量拒绝的日志同样可能阻塞，观察到停止不能代替该控制调用真实退出。
	defer func() {
		control.mu.Lock()
		control.active--
		control.mu.Unlock()
	}()
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		c.state.observeFanoutCapacityDefer(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// caller取消不证明服务端已经停止调整可见性，Source持续覆盖全部命令、解释和最终诊断。
	defer func() {
		<-s.layout.source.slots
	}()
	common.mu.Lock()
	control.mu.Lock()
	closed := common.stopped || control.stopped || c.state.registry.admission.closed()
	control.mu.Unlock()
	common.mu.Unlock()
	if closed {
		c.state.observeFanoutCapacityDefer(nil, ErrFanoutCapacityDeferClosed)
		return nil, ErrFanoutCapacityDeferClosed
	}
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutCapacityDeferVerification
			if sent {
				err = ErrFanoutCapacityDeferUnknown
			}
		}
		// 同一CONTINUE可以再次改变可见性，未知必须先关闭共同准入并保留原意图，不能依靠重发探测结局。
		if sent && err == ErrFanoutCapacityDeferUnknown {
			c.state.protectFanoutCapacityDeferUnknown(ctx, r)
		}
		c.state.observeFanoutCapacityDefer(result, err)
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	rootAttempt, refusal, identityErr := s.readFanoutCapacityRootIdentity(ctx, r)
	if identityErr != nil {
		completed = true
		return refusal, fanoutSignalPreflightError(ctx, identityErr)
	}
	keys, args, err := s.fanoutCapacityDeferPacket(r, rootAttempt)
	if err != nil {
		completed = true
		return nil, err
	}
	script := deferFanoutCapacityScript
	if r.description.AssignmentEpoch > 0 {
		script = deferReassignedFanoutCapacityScript
	}
	script, keys, args = s.fanoutMaintenancePacket(ctx, r.description.FanoutID, keys[2], script, keys, args)
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	// 通知窗口先授权本次意图，Raw随后复验共同保护；不在共同锁内取得通知锁，避免停止和业务准入形成锁环。
	notificationCall, admissionErr := prepareFanoutNotificationWrite(ctx, "capacity", r.description.IntentDigest)
	if admissionErr != nil {
		completed = true
		if admissionErr == ErrFanoutNotificationAdmission {
			return nil, ErrFanoutCapacityDeferClosed
		}
		return nil, admissionErr
	}
	common.mu.Lock()
	control.mu.Lock()
	closed = common.stopped || control.stopped || c.state.registry.admission.closed()
	control.mu.Unlock()
	common.mu.Unlock()
	// 停止和发送授权按同一顺序串行化；已授权调用保留真实事实，不沿停止分支假装未发送。
	if closed {
		completed = true
		return nil, ErrFanoutCapacityDeferClosed
	}
	// 最终登记等锁期间仍消耗原窗口，只有复验通过的调用才能提交容量变更并承担未决。
	if err = recordFanoutNotificationSend(ctx, notificationCall, "capacity"); err != nil {
		completed = true
		if err == ErrFanoutNotificationAdmission {
			return nil, ErrFanoutCapacityDeferClosed
		}
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	sent = true
	write := fanoutWriteAttempt{
		ctx:     ctx,
		managed: notificationCall != nil && notificationCall.fromSignalLoop,
	}
	raw, commandErr := write.eval(s.layout.source.client, script, keys, args)
	switch refusal := write.refusal(commandErr); {
	case refusal != nil:
		// 命令尚未编码 EVAL 动词，原分片的可见时刻仍由上次确认的事实支配。
		sent = false
		clearUnsentFanoutNotification(notificationCall, "capacity")
		err = fanoutSignalPreflightError(ctx, refusal)
	case commandErr == nil:
		result, err = parseFanoutCapacityDeferReply(raw, r.config)
	default:
		err = ErrFanoutCapacityDeferUnknown
	}
	completed = true
	return result, err
}

// readFanoutCapacityRootIdentity 业务作用：只读复算原普通根attempt对应的FanoutID，使最终容量提交不能承接读取后被换根的记录。
// 参数说明：
// - ctx：原总调用预算，与最终提交共享同一Source责任。
// - request：本catalog冻结的原批次、普通根及来源身份。
// 返回：规范正int32根attempt或封闭拒绝；只读异常为Verification，不产生容量写入未决。
func (s *runtimeProfileState) readFanoutCapacityRootIdentity(ctx context.Context, request *fanoutCapacityDeferRequestState) (int64, *FanoutCapacityDeferResult, error) {
	if err := layoutCallContext(ctx); err != nil {
		return 0, nil, err
	}
	d := request.description
	raw, read, err := s.layout.source.evalFanoutRead(ctx, readFanoutFinishIdentityScript, []string{d.Keys[2]}, d.FanoutID, d.RootRunID, d.Qualifier)
	if err != nil {
		readErr := s.layout.source.fanoutReadError(ctx, read, err, ErrFanoutCapacityDeferVerification)
		if refusal := fanoutSignalPreflightError(ctx, readErr); refusal == ErrFanoutHandlerAuthority {
			return 0, nil, refusal
		}
		return 0, nil, ErrFanoutCapacityDeferVerification
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 2 {
		return 0, nil, ErrFanoutCapacityDeferVerification
	}
	code, ok := fields[0].(string)
	if !ok {
		return 0, nil, ErrFanoutCapacityDeferVerification
	}
	if code != "OK" {
		if len(fields) == 1 && (code == "LIMIT" || code == "IDENTITY_MISMATCH" || code == "STORAGE_MISMATCH") {
			return 0, &FanoutCapacityDeferResult{description: FanoutCapacityDeferResultDescription{Code: code}}, ErrFanoutCapacityDeferRejected
		}
		return 0, nil, ErrFanoutCapacityDeferVerification
	}
	if len(fields) != 2 {
		return 0, nil, ErrFanoutCapacityDeferVerification
	}
	text, ok := fields[1].(string)
	if !ok || len(text) == 0 || len(text) > 10 {
		return 0, nil, ErrFanoutCapacityDeferVerification
	}
	attempt, err := runRecordInteger(text)
	if err != nil || attempt <= 0 || attempt > 2147483647 || strconv.FormatInt(attempt, 10) != text {
		return 0, nil, ErrFanoutCapacityDeferVerification
	}
	expected, err := FanoutID(d.RootRunID, attempt)
	if err != nil || expected != d.FanoutID {
		return 0, &FanoutCapacityDeferResult{description: FanoutCapacityDeferResultDescription{Code: "IDENTITY_MISMATCH"}}, ErrFanoutCapacityDeferRejected
	}
	return attempt, nil, nil
}

// fanoutCapacityDeferPacket 业务作用：保持原三键八参数CONTINUE前缀，追加目标当前状态及必要根控制，避免正文进入容量RPC。
// 参数说明：
// - request：已通过精确原声明和完整配置绑定的不可变容量请求。
// - rootAttempt：同次只读且已复算批次ID的普通根attempt。
// 返回：八键、至多三十参数且总控制最多32KiB；改派代次附同一接收的消息坐标，非法合同拒绝。
func (s *runtimeProfileState) fanoutCapacityDeferPacket(request *fanoutCapacityDeferRequestState, rootAttempt int64) ([]string, []any, error) {
	d, cfg := request.description, request.config
	if d.ShardTotal <= 0 || d.ShardTotal > MaxSnapshotMembers || d.ShardTotal > cfg.FanoutMaxMembers || d.Seq < 0 || d.Seq >= int64(d.ShardTotal) || rootAttempt <= 0 || rootAttempt > 2147483647 {
		return nil, nil, ErrFanoutCapacityDeferRequest
	}
	k := &Keyspace{state: s.layout.keyspace}
	indices, err := k.Fanout(d.Bucket)
	if err != nil {
		return nil, nil, ErrFanoutCapacityDeferRequest
	}
	codec, err := d.WireCodec.WireName()
	if err != nil {
		return nil, nil, ErrFanoutCapacityDeferRequest
	}
	keys := append([]string{}, d.Keys[:]...)
	keys = append(keys, indices.Leases, indices.Receipts, indices.Roots, indices.Completion, indices.GC)
	args := make([]any, 0, 30)
	for _, value := range d.Arguments {
		args = append(args, value)
	}
	definition := request.declaration.definition.description
	args = append(args,
		d.Qualifier,
		strconv.FormatInt(int64(d.ProtocolVersion), 10),
		d.RootRunID,
		d.SnapshotID,
		d.WorkerName,
		strconv.FormatInt(d.ContractRevision, 10),
		d.SchemaID,
		codec,
		strconv.FormatInt(int64(d.AssignmentCount), 10),
		strconv.FormatInt(int64(d.Attempt), 10),
		d.AttemptToken,
		d.TargetStartupID,
		strconv.FormatInt(int64(d.ShardTotal), 10),
		d.ExecutionKey,
		d.Namespace,
		strconv.FormatInt(cfg.FanoutMaxWaitMillis, 10),
		strconv.FormatInt(int64(cfg.FanoutDeliveryBatchSize), 10),
		strconv.FormatInt(int64(cfg.MaxParameterBytes), 10),
		strconv.FormatInt(rootAttempt, 10),
		strconv.FormatInt(int64(definition.MaxAttempts), 10),
		strconv.FormatInt(definition.RetryDelayMillis, 10),
	)
	if d.AssignmentEpoch > 0 {
		args = append(args, request.messageID)
	}
	size := 0
	for _, key := range keys {
		size += len(key)
	}
	for _, value := range args {
		size += len(value.(string))
	}
	if size > MaxFanoutCapacityDeferRequestBytes {
		return nil, nil, ErrFanoutCapacityDeferRequest
	}
	return keys, args, nil
}

// protectFanoutCapacityDeferUnknown 业务作用：在诊断前保存可能已调整可见性或容量起点的责任，关闭共同接收、领取及容量准入。
// 参数说明：
// - ctx：原实际调用的节点责任上下文，取消不抹去该归属。
// - request：本次已授权发送的原分片、assignment、历史attempt-token和意图。
// 返回：无；未决只保存有界控制，不补做、重放、清除其它域账本或释放真实在途。
func (s *fanoutHandlerCatalogState) protectFanoutCapacityDeferUnknown(ctx context.Context, request *fanoutCapacityDeferRequestState) {
	common, control := &s.accept, &s.capacity
	common.mu.Lock()
	control.mu.Lock()
	// 可见性和ready可能只发布其一，先共同关门再留账，日志阻塞不能让原意图再次进入发送。
	common.stopped, control.stopped = true, true
	if control.unsettled == nil {
		control.unsettled = make(map[fanoutCapacityDeferPendingKey]FanoutCapacityDeferPendingDescription)
	}
	d := request.description
	key := fanoutCapacityDeferPendingKey{
		fanoutID: d.FanoutID,
		seq:      d.Seq,
		epoch:    d.AssignmentEpoch,
		attempt:  d.Attempt,
		token:    d.AttemptToken,
		intent:   d.IntentDigest,
	}
	control.unsettled[key] = FanoutCapacityDeferPendingDescription{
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
	control.mu.Unlock()
	common.mu.Unlock()
	protectFanoutHandlerUnsettled(ctx, true)
	protectOrdinaryUnknown(ctx, ErrFanoutCapacityDeferUnknown)
}
