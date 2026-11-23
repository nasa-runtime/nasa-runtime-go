package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"strconv"
)

var (
	ErrFanoutRootPrepareRejected = errors.New("nadis/job: fanout root preparation refused")
	ErrFanoutRootPrepareUnknown  = errors.New("nadis/job: fanout root preparation outcome unknown")
)

//go:embed lua/prepare_fanout_root.lua
var prepareFanoutRootScript string

// PrepareFanoutRoot 业务作用：在原普通根仍持有持久租约时提交一次准备意图，将普通租约原子切换为Fanout创建等待。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，来源额度保留到真实命令、解释与最终日志退出。
// - request：本profile原私有来源、完整参数、普通根与非空目标快照冻结的准备意图，不接受描述重建。
// 返回：完整PREPARED或同一冻结意图的ADOPTED；保护拒绝保留固定类别，异常或协议未知无部分回执。不自动重发、建立Fanout桶或扩展原创建截止；本入口提供持久准备，调用方仍须关闭普通业务及完成权威。
func (p *RuntimeProfile) PrepareFanoutRoot(ctx context.Context, request *FanoutRootPrepareRequest) (*FanoutRootPrepareResult, error) {
	return p.prepareFanoutRoot(ctx, request, nil)
}

// prepareFanoutRoot 业务作用：为持久根准备保留统一发送及真实退出边界，使受管调用能在低层日志之前发布权威移交或未知保护。
// 参数说明：
// - ctx：原单次命令预算，不为确认、摘要或发送重置。
// - request：本profile原私有冻结准备请求，入口先保存原state再进入任何可回调的借用I/O。
// - observer：内部权威观察，仅做保护状态发布；sent区分已经取得准备命令发送许可与尚未提交。
// 返回：严格完整回执或固定错误，Source与观察责任覆盖全部真实日志；未知不自动清账或恢复普通完成入口。
func (p *RuntimeProfile) prepareFanoutRoot(ctx context.Context, request *FanoutRootPrepareRequest, observer func(result *FanoutRootPrepareResult, err error, sent bool)) (result *FanoutRootPrepareResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil {
		return nil, ErrFanoutRootPrepareRequest
	}
	r := request.state
	if r.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config || r.snapshot.keyspace != s.layout.keyspace || r.snapshot.config != s.description.Config {
		return nil, ErrFanoutRootPrepareRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	keys, args, err := s.fanoutRootPreparePlan(r)
	if err != nil {
		return nil, err
	}
	// 确认与后续发送共享入口冻结的原来源，借用回调不能通过改写公开wrapper重定向准备意图。
	if err := (&RuntimeProfile{state: s}).Confirm(ctx); err != nil {
		s.observeFanoutRootPrepare(nil, err)
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutRootPrepare(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 准备可能已经改变完成路径，取消不能释放尚未退出的命令、解释或日志责任。
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutRootPrepareUnknown
		}
		if observer != nil {
			observer(result, err, sent)
		}
		if sent {
			// 已发出的准备未知时根可能已离开普通执行路径，节点共同保护必须先于任何低层诊断。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutRootPrepare(result, err)
	}()
	s.recoverFanoutRootPrepareCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 从发送许可开始保留可能移交普通完成权威的责任，不用传输失败推断没有持久副作用。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, prepareFanoutRootScript, keys, args...).Result()
	if commandErr != nil {
		result, err = nil, ErrFanoutRootPrepareUnknown
	} else {
		result, err = parseFanoutRootPrepareReply(raw, r.config.FanoutCreateTimeoutMillis)
		if err == nil {
			// 只有完整准备确认才携带原冻结请求，后续跨槽创建不能借用另一来源或另一份意图的回执。
			result.prepared = r
		}
	}
	completed = true
	return result, err
}

// fanoutRootPreparePlan 业务作用：从原私有请求派生普通合同、排他槽和fence门禁，并绑定完整快照字节而非可漂移描述。
// 参数说明：
// - request：已经核对同来源及完整参数的原冻结准备state。
// 返回：原四键七基础参数加同槽两键与十一项可信门禁；派生失败整体拒绝，不访问Redis或改写快照。
func (s *runtimeProfileState) fanoutRootPreparePlan(request *fanoutRootPrepareRequestState) ([]string, []any, error) {
	v := request.description
	k := &Keyspace{state: request.declaration.keyspace}
	indexes, err := k.Shard(v.Shard)
	if err != nil {
		return nil, nil, ErrFanoutRootPrepareRequest
	}
	d := request.declaration.definition.description
	concurrency, err := d.Concurrency.WireName()
	if err != nil {
		return nil, nil, ErrFanoutRootPrepareRequest
	}
	codec, err := v.WireCodec.WireName()
	if err != nil {
		return nil, nil, ErrFanoutRootPrepareRequest
	}
	guard := []string{
		strconv.FormatInt(int64(v.RootAttempt), 10),
		v.JobName,
		v.WorkerName,
		v.Qualifier,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		strconv.FormatInt(d.DefinitionRevision, 10),
		strconv.FormatInt(d.ContractRevision, 10),
		d.SchemaID,
		d.WireCodecs,
		concurrency,
	}
	guard = append(guard, s.fanoutRootPrepareDigest(v, guard, codec, string(request.snapshot.wireJSON)))
	args := make([]any, 0, 18)
	for _, value := range v.Arguments {
		args = append(args, value)
	}
	for _, value := range guard {
		args = append(args, value)
	}
	return append(v.Keys[:], indexes.Running, indexes.Fences), args, nil
}

// fanoutRootPrepareDigest 业务作用：将准备时冻结的普通根合同和目标快照绑定到同一跨槽意图。
// 参数说明：
// - v：原准备参数与目标合同描述。
// - guard：十个有序的普通根身份与定义字段。
// - codec：目标快照的原选定编码。
// - snapshotWire：原快照的规范 JSON 字节。
// 返回：完整准备摘要，供写入口或持久材料接续逐项比对。
func (s *runtimeProfileState) fanoutRootPrepareDigest(v FanoutRootPrepareRequestDescription, guard []string, codec, snapshotWire string) string {
	parts := append([]string{}, v.Arguments[:]...)
	parts = append(parts, guard...)
	parts = append(parts,
		v.Namespace,
		s.layout.description.Fingerprint,
		s.description.Fingerprint,
		v.TargetWorkerName,
		strconv.FormatInt(v.TargetContractRevision, 10),
		v.TargetSchemaID,
		codec,
		snapshotWire,
	)
	digest := framedJobDigest(parts...)
	return hex.EncodeToString(digest[:])
}

// parseFanoutRootPrepareReply 业务作用：整体核对根准备类别、完整时刻及原创建截止，畸形回执不能形成已移交证明。
// 参数说明：
// - raw：一次真实脚本响应，只接纳有界文本数组，不调用任意对象方法。
// - duration：原冻结的正创建预算，首次PREPARED必须恰好按此值形成截止。
// 返回：完整PREPARED、ADOPTED或单项拒绝；未知、额外字段、非规范整数或因果关系不成立整体Unknown，无局部时刻。
func parseFanoutRootPrepareReply(raw any, duration int64) (*FanoutRootPrepareResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return nil, ErrFanoutRootPrepareUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutRootPrepareUnknown
	}
	code, err := ParseFanoutRootPrepareCode(name)
	if err != nil {
		return nil, ErrFanoutRootPrepareUnknown
	}
	view := FanoutRootPrepareResultDescription{Code: code}
	if code != FanoutRootPreparePrepared && code != FanoutRootPrepareAdopted {
		if len(fields) != 1 {
			return nil, ErrFanoutRootPrepareUnknown
		}
		return &FanoutRootPrepareResult{description: &view}, ErrFanoutRootPrepareRejected
	}
	want := 2
	if code == FanoutRootPreparePrepared {
		want = 3
	}
	if len(fields) != want {
		return nil, ErrFanoutRootPrepareUnknown
	}
	var values [2]int64
	for index, field := range fields[1:] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutRootPrepareUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 {
			return nil, ErrFanoutRootPrepareUnknown
		}
		values[index] = value
	}
	if code == FanoutRootPreparePrepared {
		if duration <= 0 || duration > MaxPersistentInteger-values[0] || values[1] != values[0]+duration {
			return nil, ErrFanoutRootPrepareUnknown
		}
		view.RedisNow, view.CreateDeadlineAt = values[0], values[1]
	} else {
		view.CreateDeadlineAt = values[0]
	}
	return &FanoutRootPrepareResult{description: &view}, nil
}
