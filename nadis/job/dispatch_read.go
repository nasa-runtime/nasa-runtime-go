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
// 返回：精确有界读取事实；未知可能已接管或拉取PEL，先关闭准入并保留待核对责任，不自动重发。
func (p *dispatchPoll) readDispatch(parent context.Context) (reply *dispatchReadReply, err error) {
	defer p.releaseReader()
	s := p.consumer
	profile := &RuntimeProfile{state: s.catalog.profile}
	deadline := minDispatchDeadline(p.nodeDeadline, time.Now().Add(30*time.Second))
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	if err = profile.Confirm(ctx); err != nil {
		s.observeDispatch(err)
		return nil, err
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
	}()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	if p.heartbeat != nil {
		if s.dispatchReadClosed() {
			completed = true
			return nil, ErrHandlerAdmission
		}
		// 来源确认可能经过网络或外部hook；最终读取授权必须重新核对原监督，暂停不产生PEL未知。
		if authorityErr := supervisedDispatchReadAuthority(s.catalog.registry, p.heartbeat); authorityErr != nil {
			completed = true
			if s.dispatchReadClosed() {
				return nil, ErrHandlerAdmission
			}
			return nil, authorityErr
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
