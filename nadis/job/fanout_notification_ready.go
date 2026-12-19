package job

import (
	"context"
	_ "embed"
	"strconv"
)

//go:embed lua/read_fanout_notification_ready.lua
var readFanoutNotificationReadyScript string

type fanoutNotificationReady struct {
	code    string
	now     int64
	visible int64
}

// probeReady 业务作用：用同桶服务器时刻观察当前就绪信号，避免将正常等待当作一次执行器失败。
// 参数说明：
// - ctx：原通知调用预算，RPC另受原节点窗口约束。
// - request：本通知形成的不可变领取定位，不提供当前执行许可。
// 返回：完整READY、WAIT或已前进STALE。信号循环的旧提示到期为资格拒绝，保留真实来源或协议错误。Source归本通知控制，等待和诊断真实退出后释放，进入子业务前必须先releaseProbe。
func (p *fanoutNotificationCall) probeReady(ctx context.Context, request *FanoutStartRequest) (result fanoutNotificationReady, err error) {
	s := p.consumer.catalog.profile
	rpc, cancel := p.rpcContext(ctx, false)
	defer cancel()
	if p.fromSignalLoop {
		defer func() {
			err = fanoutSignalReadError(ctx, rpc, p.nodeDeadline, err)
		}()
	}
	if err := layoutCallContext(rpc); err != nil {
		return result, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
		p.probeHeld = true
	default:
		return result, ErrSourceBusy
	}
	// 这是父通知的直接RPC额度，跨等待或失败诊断保留；不得带着该额度调用仍需Source的子执行器。
	if err := s.readFanoutDeliveryMarkers(rpc); err != nil {
		return result, err
	}
	// 标记回执不延长原通知窗口，只有仍在有效期内才能发送下一次 Ready 读取。
	if err := layoutCallContext(rpc); err != nil {
		return result, err
	}
	d := request.state.description
	n := d.AcceptRequest.Notification
	codec, codecErr := d.AcceptRequest.WireCodec.WireName()
	if codecErr != nil {
		return result, ErrFanoutNotificationVerification
	}
	raw, read, commandErr := s.layout.source.evalFanoutRead(rpc, readFanoutNotificationReadyScript, []string{
		d.Keys[0],
		d.Keys[2],
		d.Keys[3],
	},
		n.FanoutID,
		strconv.FormatInt(n.Seq, 10),
		n.Receiver.Identity.NodeIdentity,
		n.Receiver.Identity.StartupID,
		strconv.FormatInt(n.AssignmentEpoch, 10),
		n.Receiver.WorkerName,
		strconv.FormatInt(n.Receiver.ContractRevision, 10),
		n.Receiver.SchemaID,
		codec,
		n.Receiver.Qualifier,
		d.AcceptRequest.RootRunID,
		d.AcceptRequest.SnapshotID,
		strconv.FormatInt(s.description.Config.FanoutMaxWaitMillis, 10),
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
	)
	if commandErr != nil {
		if p.fromSignalLoop {
			return result, s.layout.source.fanoutReadError(rpc, read, commandErr, ErrFanoutNotificationVerification)
		}
		return result, ErrFanoutNotificationVerification
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return result, ErrFanoutNotificationVerification
	}
	code, ok := fields[0].(string)
	if !ok {
		return result, ErrFanoutNotificationVerification
	}
	if code == "STALE" && len(fields) == 1 {
		return fanoutNotificationReady{code: code}, nil
	}
	if len(fields) != 3 || (code != "READY" && code != "WAIT") {
		return result, ErrFanoutNotificationVerification
	}
	numbers := [2]int64{}
	for index, field := range fields[1:] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return result, ErrFanoutNotificationVerification
		}
		value, parseErr := runRecordInteger(text)
		if parseErr != nil || value <= 0 || strconv.FormatInt(value, 10) != text {
			return result, ErrFanoutNotificationVerification
		}
		numbers[index] = value
	}
	if (code == "WAIT" && numbers[1] <= numbers[0]) || (code == "READY" && numbers[1] > numbers[0]) {
		return result, ErrFanoutNotificationVerification
	}
	return fanoutNotificationReady{
		code:    code,
		now:     numbers[0],
		visible: numbers[1],
	}, nil
}

// releaseProbe 业务作用：在等待或诊断真实结束后归还直接探测额度，或在进入子RPC前明确交接Source责任。
// 参数说明: 无。
// 返回：无；只释放本通知实际持有的一次探测额度，不提前释放仍在执行的任何子RPC。
func (p *fanoutNotificationCall) releaseProbe() {
	if p.probeHeld {
		<-p.consumer.catalog.profile.layout.source.slots
		p.probeHeld = false
	}
}
