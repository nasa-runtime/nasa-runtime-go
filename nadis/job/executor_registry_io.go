package job

import (
	"context"
	_ "embed"
	"strconv"
	"time"
)

//go:embed lua/executor_register_capabilities.lua
var executorRegisterScript string

//go:embed lua/executor_unregister.lua
var executorUnregisterScript string

type executorRegistryRequest struct {
	declaration *executorDeclarationState
	state       string
	unregister  bool
}

type executorRegistryReply struct {
	registration ExecutorRegisterResult
	unregister   ExecutorUnregisterCode
}

// Register 业务作用：显式发布固定集合内一个Worker的执行器存活与角色合同，当前进程必须自行保证相应Handler已经安装。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原调用，总期限覆盖确认、写入、解释与终态日志。
// - declaration：原固定集合中的同一私有声明，不能用相同描述替换或临时追加Worker。
// - state：明确ACTIVE或DRAINING，不从Handler或本地时钟推断状态。
// 返回：完整存活与心跳回执；迟到OK仍交付持久事实，本地窗口耗尽时返回ErrExecutorAuthorityExpired，Worker已退役时返回ErrExecutorCapabilityWithdrawn，不恢复对应入口。已知拒绝保留类别，未知为零结果且保留注销坐标。不安装Handler、不启动心跳或取得执行租约，普通定义不发布Fanout能力。
func (r *ExecutorRegistry) Register(ctx context.Context, declaration *ExecutorDeclaration, state ExecutorState) (ExecutorRegisterResult, error) {
	if r == nil || r.state == nil {
		return ExecutorRegisterResult{}, ErrExecutorRegistry
	}
	if declaration == nil || declaration.state == nil {
		return ExecutorRegisterResult{}, ErrExecutorRegistry
	}
	member := false
	for _, known := range r.state.declarations {
		if known == declaration.state {
			member = true
			break
		}
	}
	name, err := state.WireName()
	if !member || err != nil {
		return ExecutorRegisterResult{}, ErrExecutorRegistry
	}
	r.state.mu.Lock()
	_, retired := r.state.retiredCapabilities[declaration.state]
	r.state.mu.Unlock()
	if retired {
		r.state.observeRegistry(executorRegistryRequest{}, executorRegistryReply{}, ErrExecutorCapabilityWithdrawn)
		return ExecutorRegisterResult{}, ErrExecutorCapabilityWithdrawn
	}
	reply, err := r.state.call(ctx, executorRegistryRequest{
		declaration: declaration.state,
		state:       name,
	})
	return reply.registration, err
}

// Unregister 业务作用：先永久关闭本地登记，再按全部固定坐标撤销原执行器和能力残留，未知写入不能被遗忘。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的清理调用；取消或拒忙不意味着已经注销，宿主须在真实操作退出后再次显式调用。
// 返回：OK或NOT_FOUND确认固定坐标已撤销；身份或存储拒绝保留待清理责任，未知不假定回滚。借用客户端须保留到清理结局明确；不等待或取消Handler，不删除共享Worker绑定与合同。
func (r *ExecutorRegistry) Unregister(ctx context.Context) (ExecutorUnregisterCode, error) {
	if err := r.StopAdmission(); err != nil {
		return 0, err
	}
	reply, err := r.state.call(ctx, executorRegistryRequest{
		unregister: true,
	})
	return reply.unregister, err
}

// call 业务作用：在唯一真实操作责任下执行登记或注销，先复验发送许可，再解释完整回执并保留未知清理责任。
// 参数说明：
// - ctx：原总期限，不重建或延长。
// - request：内部固定声明及合法状态，或使用全量坐标的注销请求。
// 返回：完整类型化回执；命令、异常或协议未知为零结果。来源额度与操作责任覆盖真实命令、解释和日志退出，Goexit继续执行原退出语义。
func (s *executorRegistryState) call(ctx context.Context, request executorRegistryRequest) (reply executorRegistryReply, err error) {
	if err := layoutCallContext(ctx); err != nil {
		return executorRegistryReply{}, err
	}
	if request.unregister {
		s.mu.Lock()
		complete, code := s.unregistered && !s.active, s.lastUnregister
		s.mu.Unlock()
		if complete {
			return executorRegistryReply{
				unregister: code,
			}, nil
		}
	}
	if err := s.begin(!request.unregister); err != nil {
		s.observeRegistry(request, executorRegistryReply{}, err)
		return executorRegistryReply{}, err
	}
	// 注销不能越过尚未结束的登记，终态日志阻塞时也仍保留唯一操作责任。
	defer s.finish()
	hasSlot := false
	defer func() {
		if hasSlot {
			<-s.profile.layout.source.slots
		}
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			reply, err = executorRegistryReply{}, ErrExecutorRegistryUnknown
			// 异常退出可能来自借用确认链，保守保留全部清理坐标，不能用缺少本地回执推断没有外部事实。
			s.mu.Lock()
			s.cleanupPending = true
			if !request.unregister {
				s.registrationUncertain = true
			}
			s.mu.Unlock()
		}
		expired := !request.unregister && s.recheckLiveness()
		if expired {
			if err == nil {
				err = ErrExecutorAuthorityExpired
			} else if err != ErrExecutorAuthorityExpired {
				s.observeAuthorityExpiry()
			}
		}
		s.observeRegistry(request, reply, err)
		if !request.unregister && !expired && s.recheckLiveness() {
			s.observeAuthorityExpiry()
			if err == nil {
				err = ErrExecutorAuthorityExpired
			}
		}
	}()
	if !request.unregister {
		// 新登记必须确认原布局和运行参数，不能把纯本地声明直接提升为持久能力。
		if err := (&RuntimeProfile{
			state: s.profile,
		}).Confirm(ctx); err != nil {
			completed = true
			return executorRegistryReply{}, err
		}
	}
	select {
	case s.profile.layout.source.slots <- struct{}{}:
		hasSlot = true
	default:
		completed = true
		return executorRegistryReply{}, ErrSourceBusy
	}
	s.observeRegistryCapacityRecovery()
	// 注销只使用冻结坐标和完整身份门禁，不因companion已变化而遗留本进程先前发布的能力。
	keys, args, script := s.unregisterKeys, s.unregisterArgs(), executorUnregisterScript
	if !request.unregister {
		keys, args, script = request.declaration.keys[:], s.registrationArgs(request), executorRegisterScript
	}
	// 确认与恢复日志可能耗尽期限；最后复验后才取得发送许可，撤权先于许可时不开发送。
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return executorRegistryReply{}, err
	}
	if err := s.authorize(request); err != nil {
		completed = true
		return executorRegistryReply{}, err
	}
	started := time.Now()
	raw, commandErr := s.profile.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if commandErr != nil {
		err = ErrExecutorRegistryUnknown
	} else if request.unregister {
		reply.unregister, err = parseExecutorUnregister(raw)
		if err == nil {
			// 完整撤销事实先于日志发布；操作与来源额度仍保留至日志真实退出。
			s.mu.Lock()
			s.cleanupPending, s.unregistered, s.lastUnregister = false, true, reply.unregister
			s.pendingHeartbeat, s.heartbeatBinding = nil, nil
			s.confirmedRevision = 0
			clear(s.confirmedFanout)
			clear(s.confirmedWorkers)
			s.confirmedState = ""
			s.mu.Unlock()
		}
	} else {
		reply.registration, err = parseExecutorRegistration(raw, request.declaration.description.ExpireMillis)
		s.mu.Lock()
		if err == nil {
			// 只有完整登记回执能初始化后续心跳权威，未知能力仍只保留注销坐标，不能被续租重新发布。
			s.confirmedRevision = reply.registration.HeartbeatRevision
			s.confirmedWorkers[request.declaration] = struct{}{}
			s.confirmedState = request.state
			s.registrationUncertain = false
			s.heartbeatBinding = &executorHeartbeatBinding{
				keyspace: s.profile.layout.keyspace,
				identity: s.identity,
				revision: s.confirmedRevision,
			}
			_, retired := s.retiredCapabilities[request.declaration]
			if request.declaration.description.FanoutCapable && !retired {
				s.confirmedFanout[request.declaration] = struct{}{}
			}
			err = s.adoptLivenessLocked(started, reply.registration.ExpireAt-reply.registration.RedisNow, reply.registration.HeartbeatRevision)
			if err == nil && retired {
				err = ErrExecutorCapabilityWithdrawn
			}
		} else if err == ErrExecutorRegistryUnknown {
			s.registrationUncertain = true
		}
		s.mu.Unlock()
	}
	if commandErr != nil && !request.unregister {
		s.mu.Lock()
		s.registrationUncertain = true
		s.mu.Unlock()
	}
	completed = true
	return reply, err
}

// registrationArgs 业务作用：按原登记十六参数顺序写出冻结身份与Worker合同，不把运行时观测摘要当成兼容权威。
// 参数说明：
// - request：原固定声明与合法状态。
// 返回：有界原序参数；普通声明的Fanout标志为0，不进入能力快照。
func (s *executorRegistryState) registrationArgs(request executorRegistryRequest) []any {
	d := &request.declaration.description
	fanout := "0"
	if d.FanoutCapable {
		fanout = "1"
	}
	return []any{
		d.Identity.ExecutorID,
		d.Identity.NodeIdentity,
		d.Identity.StartupID,
		d.Identity.ApplicationName,
		d.Runtime,
		request.state,
		d.WorkerName,
		strconv.FormatInt(d.ContractRevision, 10),
		d.SchemaID,
		d.WireCodecs,
		d.ImplementationDigest,
		strconv.FormatInt(int64(d.Capacity), 10),
		strconv.FormatInt(d.ExpireMillis, 10),
		d.CapabilityDigest,
		d.CanonicalDigest,
		fanout,
	}
}

// unregisterArgs 业务作用：为原执行器撤销增加完整节点、启动与应用身份，防止同名主记录被覆盖后误撤销他人。
// 参数说明: 无。
// 返回：冻结四项身份，不包含可变Worker集合或客户端材料。
func (s *executorRegistryState) unregisterArgs() []any {
	i := &s.identity.description
	return []any{
		i.ExecutorID,
		i.NodeIdentity,
		i.StartupID,
		i.ApplicationName,
	}
}

// parseExecutorRegistration 业务作用：复验登记回执的完整因果关系，不让任意整数冒充本次存活与心跳事实。
// 参数说明：
// - raw：真实脚本原始响应，不调用任意对象方法。
// - expiry：原冻结失效时长，成功截止必须恰为权威时刻加此值。
// 返回：完整OK或已知拒绝；形状、类别、时刻、截止或修订不成立整体Unknown，不交付部分事实。
func parseExecutorRegistration(raw any, expiry int64) (ExecutorRegisterResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return ExecutorRegisterResult{}, ErrExecutorRegistryUnknown
	}
	name, ok := fields[0].(string)
	if !ok {
		return ExecutorRegisterResult{}, ErrExecutorRegistryUnknown
	}
	code, err := ParseExecutorRegisterCode(name)
	if err != nil {
		return ExecutorRegisterResult{}, ErrExecutorRegistryUnknown
	}
	if code != ExecutorRegisterOK {
		if len(fields) != 1 {
			return ExecutorRegisterResult{}, ErrExecutorRegistryUnknown
		}
		return ExecutorRegisterResult{
			Code: code,
		}, ErrExecutorRegistryRejected
	}
	if len(fields) != 4 {
		return ExecutorRegisterResult{}, ErrExecutorRegistryUnknown
	}
	var values [3]int64
	for index := range values {
		text, ok := fields[index+1].(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return ExecutorRegisterResult{}, ErrExecutorRegistryUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 {
			return ExecutorRegisterResult{}, ErrExecutorRegistryUnknown
		}
		values[index] = value
	}
	if expiry <= 0 || expiry > MaxPersistentInteger-values[0] || values[1] != values[0]+expiry {
		return ExecutorRegisterResult{}, ErrExecutorRegistryUnknown
	}
	return ExecutorRegisterResult{
		Code:              code,
		RedisNow:          values[0],
		ExpireAt:          values[1],
		HeartbeatRevision: values[2],
	}, nil
}

// parseExecutorUnregister 业务作用：只接受完整封闭的撤销结局，未知尾字段不能冒充全量注销证据。
// 参数说明：
// - raw：真实脚本单项响应。
// 返回：OK或NOT_FOUND为已确认撤销，身份或存储拒绝保留类别；未知响应返回零值与Unknown。
func parseExecutorUnregister(raw any) (ExecutorUnregisterCode, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) != 1 {
		return 0, ErrExecutorRegistryUnknown
	}
	name, ok := fields[0].(string)
	if !ok {
		return 0, ErrExecutorRegistryUnknown
	}
	code, err := ParseExecutorUnregisterCode(name)
	if err != nil {
		return 0, ErrExecutorRegistryUnknown
	}
	if code == ExecutorUnregisterStaleExecutor || code == ExecutorUnregisterStorageMismatch {
		return code, ErrExecutorRegistryRejected
	}
	return code, nil
}
