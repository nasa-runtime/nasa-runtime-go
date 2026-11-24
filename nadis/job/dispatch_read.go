package job

import (
	"context"
	_ "embed"
	"strconv"
	"time"
)

const (
	MaxDispatchFields        = 16
	MaxDispatchFieldBytes    = 1024
	MaxDispatchMetadataBytes = 4096
)

//go:embed lua/read_dispatch.lua
var readDispatchScript string

type dispatchReadReply struct {
	empty     bool
	reclaimed bool
	poison    bool
	cursor    string
	deleted   int
	messageID string
	jobName   string
	runID     string
}

// readDispatch 业务作用：在来源、运行参数及可选恢复监督授权后读取原Worker消息，Source额度覆盖真实命令、解释及诊断。
// 参数说明：
// - parent：原业务上下文，读取还受原节点及30秒预算约束。
// 返回：精确有界读取事实。受管循环可在修改 PEL 前退避，只读拒绝不授予派发资格。已发送未知先关闭准入并保留待核对责任。
func (p *dispatchPoll) readDispatch(parent context.Context) (reply *dispatchReadReply, err error) {
	defer p.releaseReader()
	s := p.consumer
	profile := &RuntimeProfile{state: s.catalog.profile}
	deadline := minDispatchDeadline(p.nodeDeadline, time.Now().Add(30*time.Second))
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	managed := p.loop != nil && len(p.loop.readRetry) != 0
	if managed {
		// 并发轮询可能在上次读取交还前选中同一 Stream，持有固定 reader 后必须再查退避时刻。
		if p.loop.dispatchReadBackingOff(p.worker, time.Now()) {
			return nil, errDispatchReadBackoff
		}
	} else {
		if err = profile.Confirm(ctx); err != nil {
			s.observeDispatch(err)
			return nil, err
		}
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	source := s.catalog.profile.layout.source
	select {
	case source.slots <- struct{}{}:
	default:
		s.observeDispatch(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			reply, err = nil, ErrDispatchUnknown
		}
		if err != nil {
			if p.readMayExist && err != ErrDispatchStorage {
				p.unsettled = true
			}
			if p.readMayExist || err == ErrDispatchStorage {
				p.protect()
			}
			s.observeDispatch(err)
		}
		if managed && completed {
			err = p.loop.finishManagedDispatchRead(p.worker, err)
		}
	}()
	if managed {
		// 节点已经建立布局。消费前只核对现存合同，读故障或静态拒绝均不能推进消费组或 PEL。
		if err = profile.state.readFanoutDeliveryMarkers(ctx); err != nil {
			completed = true
			if err == ErrFanoutDeliveryVerification {
				err = ErrDispatchRead
			}
			return nil, err
		}
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	if p.loop != nil && (managed || p.loop.heartbeat != nil) {
		// 布局复验可能与停机、待确认心跳或订阅失效并发，只有仍活跃的同一节点可发送消费命令。
		if err := p.recheckDispatchLoopRead(); err != nil {
			completed = true
			return nil, err
		}
	}
	binding := s.bindings[p.worker]
	config := s.catalog.profile.description.Config
	// 从发送许可开始保留可能改变PEL的责任，取消或异常不能被解释为未读取。
	p.readMayExist = true
	raw, commandErr := source.client.Eval(ctx, readDispatchScript, []string{binding.stream},
		s.catalog.profile.layout.description.DispatchGroup,
		s.catalog.registry.identity.description.ExecutorID,
		strconv.FormatInt(config.XAutoClaimMinIdleMillis, 10),
		p.cursor,
		source.qualifier,
		binding.worker,
		strconv.FormatInt(int64(s.catalog.profile.layout.description.ProtocolVersion), 10),
		strconv.Itoa(MaxDispatchFields),
		strconv.Itoa(MaxDispatchFieldBytes),
		strconv.Itoa(MaxDispatchMetadataBytes),
	).Result()
	if commandErr != nil {
		err = ErrDispatchUnknown
	} else {
		reply, err = parseDispatchReply(raw, source.qualifier)
	}
	if err == nil {
		p.readKnown = true
		if !reply.empty {
			p.result.description.Received = true
			p.result.description.Reclaimed = reply.reclaimed
			p.result.description.MessageID = reply.messageID
			p.result.description.JobName = reply.jobName
			p.result.description.RunID = reply.runID
		}
		p.result.description.DeletedPending = reply.deleted
		s.mu.Lock()
		s.cursors[p.worker] = reply.cursor
		s.mu.Unlock()
		if reply.poison {
			p.result.description.Received = true
			p.result.description.MessageID = reply.messageID
			p.result.description.Reclaimed = reply.reclaimed
			err = ErrDispatchRecord
		} else {
			s.recoverDispatch(0)
			s.recoverDispatch(6)
		}
	}
	completed = true
	return reply, err
}

// recheckDispatchLoopRead 业务作用：在发送可能接管消息的命令前复验本地停止、原节点权威及当前心跳阶段。
// 参数说明: 无。
// 返回：当前仍可读取则成功。已关闭、暂停或失权交付原固定类别，不创建 PEL 责任。
func (p *dispatchPoll) recheckDispatchLoopRead() error {
	s := p.consumer
	if s.dispatchReadClosed() {
		return ErrHandlerAdmission
	}
	phase, _, err := p.loop.dispatchNodeState()
	if s.dispatchReadClosed() {
		return ErrHandlerAdmission
	}
	if err != nil || phase == dispatchNodeDraining {
		return ErrHandlerAuthority
	}
	if phase == dispatchNodeWaiting {
		return errDispatchSupervisionPaused
	}
	return nil
}

// minDispatchDeadline 业务作用：只采用更早的原节点或单次命令截止，避免从接收时刻重置权威窗口。
// 参数说明：
// - left：原保守单调截止。
// - right：当前阶段最多30秒的截止。
// 返回：更早时刻，不修改两份证据。
func minDispatchDeadline(left, right time.Time) time.Time {
	if left.Before(right) {
		return left
	}
	return right
}

// parseDispatchReply 业务作用：独立复验读取回执形状、预算、来源及规范身份，原始客户端hook不能绕过业务消息门禁。
// 参数说明：
// - raw：一次真实脚本回复，仅接纳固定有界文本数组。
// - qualifier：原私有来源名称，消息不得选择另一个来源。
// 返回：EMPTY、NEW、CLAIMED或已知POISON定位；损坏形状整体Unknown，消息内容不成立返回固定拒绝，不交付部分业务材料。
func parseDispatchReply(raw any, qualifier string) (*dispatchReadReply, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 7 {
		return nil, ErrDispatchUnknown
	}
	values := make([]string, len(fields))
	for index, value := range fields {
		text, ok := value.(string)
		if !ok || len(text) > 128 {
			return nil, ErrDispatchUnknown
		}
		values[index] = text
	}
	if len(values) == 1 && values[0] == "STORAGE_MISMATCH" {
		return nil, ErrDispatchStorage
	}
	if len(values) < 3 || values[1] != "0-0" && !manualFireStreamID(values[1]) {
		return nil, ErrDispatchUnknown
	}
	deleted, err := runRecordInteger(values[2])
	if err != nil || deleted > 10 {
		return nil, ErrDispatchUnknown
	}
	reply := &dispatchReadReply{
		cursor:  values[1],
		deleted: int(deleted),
	}
	switch values[0] {
	case "EMPTY":
		if len(values) != 3 {
			return nil, ErrDispatchUnknown
		}
		reply.empty = true
	case "POISON":
		if len(values) != 6 || !manualFireStreamID(values[3]) || values[5] != "metadata" || values[4] != "NEW" && values[4] != "CLAIMED" {
			return nil, ErrDispatchUnknown
		}
		reply.poison, reply.messageID = true, values[3]
		reply.reclaimed = values[4] == "CLAIMED"
	case "NEW", "CLAIMED":
		if len(values) != 7 || !manualFireStreamID(values[3]) {
			return nil, ErrDispatchUnknown
		}
		if !canonicalName(values[4]) || !canonicalRunID(values[5]) || values[6] != qualifier {
			return nil, ErrDispatchRecord
		}
		reply.reclaimed = values[0] == "CLAIMED"
		reply.messageID, reply.jobName, reply.runID = values[3], values[4], values[5]
	default:
		return nil, ErrDispatchUnknown
	}
	return reply, nil
}
