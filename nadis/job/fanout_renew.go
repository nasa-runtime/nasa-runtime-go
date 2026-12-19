package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

var (
	ErrFanoutRenewClosed       = errors.New("nadis/job: fanout renewal admission closed")
	ErrFanoutRenewVerification = errors.New("nadis/job: fanout renewal verification unavailable")
	ErrFanoutRenewRejected     = errors.New("nadis/job: fanout renewal refused")
	ErrFanoutRenewUnknown      = errors.New("nadis/job: fanout renewal outcome unknown")
)

//go:embed lua/renew_fanout_shard.lua
var renewFanoutShardScript string

// Renew 业务作用：为原本地绑定的存活分片执行一次持久续租，并独立保留未确认的租约发布责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用；Source和Active覆盖真实命令、解释、defer及终态日志。
// - request：本catalog原私有来源、完整运行参数及精确Worker声明形成的冻结三键四参数请求。
// 返回：完整持久OK及取消信号，或带有限Code的确定拒绝；发送后异常整体Unknown，先关新续租和接收领取准入并留账。不重发、补索引、ACK消息或延长任何FanoutAttempt窗口，完整回执不因随后调用取消丢弃。
func (c *FanoutHandlerCatalog) Renew(ctx context.Context, request *FanoutRenewRequest) (result *FanoutRenewResult, err error) {
	return c.renewFanout(ctx, request, nil)
}

// renewFanout 业务作用：在单次真实持久续租责任内先交付本地保护，再输出终态诊断，并可附加原owner的只读新窗证据。
// 参数说明：
// - ctx：已裁剪至原owner窗口或原Raw预算的总调用期限。
// - request：原catalog精确绑定的冻结续租控制。
// - observer：仅本地owner路径持有的私有责任；nil保持公开Raw只交付持久事实。
// 返回：原持久事实与Raw错误；附加只读证据失败只关闭owner，不把已确认事实转换为Unknown。
func (c *FanoutHandlerCatalog) renewFanout(ctx context.Context, request *FanoutRenewRequest, observer *fanoutRenewal) (result *FanoutRenewResult, err error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	c = &FanoutHandlerCatalog{state: c.state}
	if _, bindErr := c.ResolveRenewRequest(request); bindErr != nil {
		return nil, ErrFanoutRenewRequest
	}
	r := request.state
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := c.state.profile
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		observer.protect(nil, ErrSourceBusy)
		c.state.observeFanoutRenew(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消只结束等待意图，真实命令及最终诊断退出前不能归还仍可能发布租约的来源责任。
	defer func() {
		<-s.layout.source.slots
	}()
	control := &c.state.renew
	control.mu.Lock()
	if control.stopped {
		control.mu.Unlock()
		observer.protect(nil, ErrFanoutRenewClosed)
		c.state.observeFanoutRenew(nil, ErrFanoutRenewClosed)
		return nil, ErrFanoutRenewClosed
	}
	control.active++
	control.mu.Unlock()
	defer func() {
		control.mu.Lock()
		control.active--
		control.mu.Unlock()
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutRenewVerification
			if sent {
				err = ErrFanoutRenewUnknown
			}
		}
		// 本地旧窗口、取消和异常必须在任何终态日志之前生效，阻塞诊断不能继续放行业务。
		observer.protect(result, err)
		if sent && err == ErrFanoutRenewUnknown {
			c.state.protectFanoutRenewUnknown(ctx, r)
		}
		c.state.observeFanoutRenew(result, err)
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		return nil, err
	}
	keys, args, err := s.fanoutRenewPacket(r)
	if err != nil {
		completed = true
		return nil, err
	}
	script, keys, args := nativeClaimPacket(renewFanoutShardScript, keys, args, r.native)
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
		return nil, ErrFanoutRenewClosed
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutRenewUnknown
	} else {
		result, err = parseFanoutRenewReply(raw, r.config.LeaseMillis)
	}
	completed = true
	if observer != nil {
		observer.refresh(ctx, result, err)
	}
	return result, err
}

// fanoutRenewPacket 业务作用：保留共同三键四参数前缀，并追加同槽当前控制门禁所需的冻结身份，不复制业务正文。
// 参数说明：
// - request：已通过原catalog精确绑定的不可变续租请求。
// 返回：六键二十二参数；坐标或私有来源不成立拒绝，无Redis、时钟或本地权威变动。
func (s *runtimeProfileState) fanoutRenewPacket(request *fanoutRenewRequestState) ([]string, []any, error) {
	d := request.description
	k := &Keyspace{state: s.layout.keyspace}
	root, err := k.FanoutRoot(d.FanoutID)
	if err != nil {
		return nil, nil, ErrFanoutRenewRequest
	}
	indices, err := k.Fanout(d.Bucket)
	if err != nil {
		return nil, nil, ErrFanoutRenewRequest
	}
	codec, err := d.WireCodec.WireName()
	if err != nil {
		return nil, nil, ErrFanoutRenewRequest
	}
	keys := append([]string{}, d.Keys[:]...)
	keys = append(keys, root, indices.Receipts, indices.Ready)
	args := make([]any, 0, 22)
	for _, value := range d.Arguments {
		args = append(args, value)
	}
	args = append(args,
		d.Qualifier,
		strconv.FormatInt(int64(d.ProtocolVersion), 10),
		d.FanoutID,
		strconv.FormatInt(d.Seq, 10),
		d.RootRunID,
		d.SnapshotID,
		d.WorkerName,
		strconv.FormatInt(d.ContractRevision, 10),
		d.SchemaID,
		codec,
		strconv.FormatInt(d.AssignmentEpoch, 10),
		strconv.FormatInt(int64(d.AssignmentCount), 10),
		strconv.FormatInt(int64(d.Attempt), 10),
		d.ExecutionKey,
		d.TargetNodeIdentity,
		d.TargetStartupID,
		strconv.FormatInt(int64(d.ShardTotal), 10),
		strconv.FormatInt(request.config.FanoutMaxWaitMillis, 10),
	)
	return keys, args, nil
}

// protectFanoutRenewUnknown 业务作用：在诊断之前保留可能已推进HASH或索引的续租责任，并永久关闭新的续租与业务领取。
// 参数说明：
// - ctx：原实际调用的节点责任上下文，取消不抹去未决归属。
// - request：本次已授权发送的原冻结assignment、token及意图。
// 返回：无；不回滚、补账、重发或清除原接收和领取未决，状态锁不跨日志。
func (s *fanoutHandlerCatalogState) protectFanoutRenewUnknown(ctx context.Context, request *fanoutRenewRequestState) {
	common, control := &s.accept, &s.renew
	common.mu.Lock()
	control.mu.Lock()
	// 后部索引可能尚未发布，先共同关门再留独立账，任何日志阻塞都不能让原请求被再次发送。
	common.stopped, control.stopped = true, true
	if control.unsettled == nil {
		control.unsettled = make(map[fanoutRenewPendingKey]FanoutRenewPendingDescription)
	}
	d := request.description
	key := fanoutRenewPendingKey{
		fanoutID: d.FanoutID,
		seq:      d.Seq,
		epoch:    d.AssignmentEpoch,
		token:    d.AttemptToken,
	}
	if _, exists := control.unsettled[key]; !exists {
		control.unsettled[key] = FanoutRenewPendingDescription{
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
	protectOrdinaryUnknown(ctx, ErrFanoutRenewUnknown)
}
