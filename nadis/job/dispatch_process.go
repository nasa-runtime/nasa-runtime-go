package job

import (
	"context"
	"log/slog"
	"strconv"
	"time"
)

// consume 业务作用：把真实接管或读取的单条消息路由到原Handler，缺少本地兼容绑定时按实际Stream持久延后。
// 参数说明：
// - ctx：原业务上下文，取消后只允许有界消息收口，不再开始新业务。
// 返回：已知读取、业务及延后事实；受保护或未知消息保留待核对责任，不隐式重放。
func (p *dispatchPoll) consume(ctx context.Context) (*DispatchResult, error) {
	s := p.consumer
	binding := s.bindings[p.worker]
	p.result = &DispatchResult{valid: true, description: DispatchResultDescription{
		Shard:      binding.shard,
		WorkerName: binding.worker,
	}}
	reply, err := p.readDispatch(ctx)
	if err != nil {
		return p.result, err
	}
	p.result.description.DeletedPending = reply.deleted
	if reply.empty {
		return p.result, nil
	}
	view := &p.result.description
	view.Received, view.Reclaimed = true, reply.reclaimed
	view.MessageID, view.JobName, view.RunID = reply.messageID, reply.jobName, reply.runID
	keyspace := &Keyspace{state: s.catalog.profile.layout.keyspace}
	shard, err := keyspace.ScheduleShard(reply.jobName)
	// 消息不能把当前Worker读取责任引到另一分片，否则无法保证Run与实际Stream同槽收口。
	if err != nil || shard != binding.shard {
		p.unsettled = true
		p.protect()
		s.observeDispatch(ErrDispatchRecord)
		return p.result, ErrDispatchRecord
	}
	p.runKey = handlerRunKey{
		shard: shard,
		runID: reply.runID,
	}
	s.mu.Lock()
	_, duplicate := s.runs[p.runKey]
	if !duplicate {
		s.runs[p.runKey] = false
		p.hasRun = true
	}
	stopped := s.stopped || s.admission.closed()
	s.mu.Unlock()
	index, known := s.catalog.byJob[reply.jobName]
	compatible := known && s.bindings[index].worker == binding.worker
	// 已停止、取消或缺少兼容Handler时保留消息可见性，不能把接管成功解释为本地业务已经受理。
	if duplicate || stopped || ctx.Err() != nil || !compatible {
		return p.deferDelivery(ctx)
	}
	request, err := (&HandlerCatalog{state: s.catalog}).NewRunStartRequest(reply.jobName, reply.runID, reply.messageID)
	if err != nil {
		p.unsettled = true
		p.protect()
		return p.result, err
	}
	p.result.execution, err = (&HandlerExecutor{state: s.executor}).Execute(ctx, request)
	view.HandlerInvoked = p.result.execution.Invoked
	s.executor.mu.Lock()
	childPending := s.executor.runs[p.runKey]
	childStopped := s.executor.stopped
	s.executor.mu.Unlock()
	if childPending {
		// 子owner已登记同一持久责任，外层保留Run坐标但不重复增加Unsettled数量。
		p.retainRun = true
		p.protect()
		return p.result, err
	}
	if childStopped {
		p.protect()
	}
	if err == nil || p.result.execution.Finish != nil {
		return p.result, err
	}
	if start := p.result.execution.Start; start != nil && start.description != nil {
		switch start.description.Code {
		case RunStartNotFound, RunStartDeferred, RunStartLeaseExpired, RunStartJobDeleted,
			RunStartProtocolUnsupported, RunStartConflict, RunStartStale, RunStartCancelled,
			RunStartSkipped, RunStartBlocked:
			return p.result, nil
		case RunStartSourceMismatch:
			p.protect()
			return p.result, ErrDispatchRecord
		default:
			// 保护拒绝尚未处置当前PEL，不能把没有新attempt当成消息责任已结束。
			p.unsettled, p.retainRun = true, true
			p.protect()
			return p.result, err
		}
	}
	return p.deferDelivery(ctx)
}

// deferDelivery 业务作用：在原真实消息坐标内收口未开始的业务并保留可选共同域的未知保护，调用方取消不抹除已接管PEL。
// 参数说明：
// - ctx：原业务上下文，仅保留其值，清理另有最多30秒预算。
// 返回：原延后回执；构造或持久提交失败先关门并保留待核对责任，不自动重发。
func (p *dispatchPoll) deferDelivery(ctx context.Context) (*DispatchResult, error) {
	request, err := p.deferralRequest()
	if err != nil {
		p.unsettled, p.retainRun = true, p.hasRun
		p.protect()
		return p.result, err
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if p.consumer.executor.runtime != nil {
		cleanup = context.WithValue(cleanup, runtimeHandlerAdmissionKey{}, p.consumer.executor.runtime.admission)
	}
	p.result.deferral, err = (&RuntimeProfile{state: p.consumer.catalog.profile}).DeferRun(cleanup, request)
	if err != nil {
		p.unsettled, p.retainRun = true, p.hasRun
		p.protect()
	}
	return p.result, err
}

// deferralRequest 业务作用：只从原读取owner冻结实际Stream及消息，不让缺少本地Handler的任务伪造执行器声明。
// 参数说明: 无。
// 返回：同私有Keyspace及完整配置的普通延后意图；消息定位或同槽关系不成立拒绝，不访问Redis。
func (p *dispatchPoll) deferralRequest() (*RunDeferRequest, error) {
	s := p.consumer
	view := p.result.description
	binding := s.bindings[p.worker]
	k := &Keyspace{state: s.catalog.profile.layout.keyspace}
	shard, err := k.ScheduleShard(view.JobName)
	if err != nil || shard != binding.shard || !canonicalRunID(view.RunID) || !manualFireStreamID(view.MessageID) {
		return nil, ErrDispatchRecord
	}
	indexes, err := k.Shard(shard)
	if err != nil {
		return nil, ErrDispatchRecord
	}
	run, err := k.Run(shard, view.RunID)
	if err != nil {
		return nil, ErrDispatchRecord
	}
	jobKeys, err := k.Job(shard, view.JobName)
	if err != nil {
		return nil, ErrDispatchRecord
	}
	config := s.catalog.profile.description.Config
	return &RunDeferRequest{state: &runDeferRequestState{
		keyspace: k.state,
		config:   config,
		description: RunDeferRequestDescription{
			Qualifier:  s.catalog.profile.layout.source.qualifier,
			Namespace:  k.state.config.Namespace,
			Shard:      shard,
			JobName:    view.JobName,
			WorkerName: binding.worker,
			RunID:      view.RunID,
			MessageID:  view.MessageID,
			Keys: [5]string{
				run,
				indexes.Visible,
				binding.stream,
				jobKeys.Definition,
				indexes.Completion,
			},
			Arguments: [5]string{
				view.RunID,
				view.MessageID,
				strconv.FormatInt(config.MinScanIntervalMillis, 10),
				s.catalog.profile.layout.description.DispatchGroup,
				strconv.FormatInt(config.RunRetentionMillis, 10),
			},
		},
	}}, nil
}

// protect 业务作用：在任何可能阻塞的输出之前关闭消费、子执行器及可选共同域新准入，不终止已经受理的业务或真实I/O。
// 参数说明: 无。
// 返回：两层永久关闭，所有原责任继续保留；不注销节点或关闭借用来源。
func (p *dispatchPoll) protect() {
	s := p.consumer
	// 原消息或子执行责任先发布共同保护，可能阻塞的本地诊断不能留下另一角色的新入口。
	s.executor.runtime.protectRuntimeHandler(p.unsettled || p.retainRun)
	s.mu.Lock()
	s.admission.close()
	s.stopped = true
	s.executor.mu.Lock()
	s.executor.stopped = true
	s.executor.mu.Unlock()
	s.mu.Unlock()
}

// releaseReader 业务作用：在当前读取I/O和最终诊断真实结束后交接同Worker游标许可，业务阶段仍保留外层容量。
// 参数说明: 无。
// 返回：本次读取许可只释放一次，不清除另一个后来读取的许可。
func (p *dispatchPoll) releaseReader() {
	if p.readerReleased {
		return
	}
	s := p.consumer
	s.mu.Lock()
	s.readers[p.worker] = false
	p.readerReleased = true
	s.mu.Unlock()
}

// end 业务作用：在所有真实出口保留未知消息或子执行责任，最终日志结束后才释放外层容量和唯一Run坐标。
// 参数说明: 无。
// 返回：无；panic或Goexit继续原展开但先保护，真实在途和未收口持久责任不因取消消失。
func (p *dispatchPoll) end() {
	s := p.consumer
	defer p.releaseOperation()
	s.executor.mu.Lock()
	childPending := p.hasRun && s.executor.runs[p.runKey]
	s.executor.mu.Unlock()
	if childPending {
		p.retainRun = true
		p.unsettled = false
	}
	if !p.returned {
		if !childPending && p.readMayExist && (!p.readKnown || p.result != nil && p.result.description.Received) {
			p.unsettled = true
		}
		p.protect()
	}
	if p.unsettled {
		p.protect()
		s.mu.Lock()
		s.unsettled++
		s.mu.Unlock()
	}
	if p.unsettled || childPending || !p.returned {
		s.observeDispatch(ErrDispatchUnknown)
	} else if p.result != nil && p.result.description.Received {
		s.logDispatch(slog.LevelInfo, "RedisJob dispatch handling completed", "completed", 0, 0)
	}
}

// releaseOperation 业务作用：在最终诊断及其异常展开真正结束后归还消费容量，已知未决坐标继续保留。
// 参数说明: 无。
// 返回：无；同Worker读取许可只按本owner释放，不抹除正在执行的另一个读取或持久待核对身份。
func (p *dispatchPoll) releaseOperation() {
	s := p.consumer
	p.releaseReader()
	s.mu.Lock()
	if p.hasRun && !p.retainRun && !p.unsettled {
		delete(s.runs, p.runKey)
	}
	s.workers[p.worker]--
	s.active--
	if s.active == 0 {
		close(s.idle)
	}
	s.mu.Unlock()
}
