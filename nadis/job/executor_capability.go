package job

import (
	"context"
	_ "embed"
	"errors"
)

var ErrExecutorCapabilityWithdrawn = errors.New("nadis/job: executor worker capability permanently withdrawn")

//go:embed lua/executor_remove_capability.lua
var executorRemoveCapabilityScript string

// RemoveCapability 业务作用：先永久停止本注册表对一个Worker的登记及续期，再显式撤销其已知Fanout成员，不影响其它正常Worker。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的清理调用；不因原运行参数marker变化而阻止清理。
// - declaration：原固定集合中的同一Fanout声明；宿主负责确认该Worker已无需要它的本地定义或Handler。
// 返回：OK确认该成员、八项元数据及主记录反向字段已撤销，不注销整个执行器。已知身份或存储拒绝保留类别，未知返回零值；任何结局均保留全量注销坐标且不恢复本地能力，取消或拒忙后须显式重试。
func (r *ExecutorRegistry) RemoveCapability(ctx context.Context, declaration *ExecutorDeclaration) (code ExecutorCapabilityCode, err error) {
	if r == nil || r.state == nil || declaration == nil || declaration.state == nil || !declaration.state.description.FanoutCapable {
		return 0, ErrExecutorRegistry
	}
	s, d := r.state, declaration.state
	member := false
	for _, known := range s.declarations {
		if known == d {
			member = true
			break
		}
	}
	if !member {
		return 0, ErrExecutorRegistry
	}
	s.mu.Lock()
	_, retired := s.retiredCapabilities[d]
	// 先永久移出续期集合；即使本次没有发出命令，后续心跳也不能重新发布已撤销的Worker意图。
	s.retiredCapabilities[d] = struct{}{}
	delete(s.confirmedFanout, d)
	if !retired {
		s.rotateHeartbeatBindingLocked()
	}
	s.mu.Unlock()
	if !retired {
		jobLogger.Info(
			"RedisJob executor worker capability admission withdrawn",
			"source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id,
			"operation", "executor_remove_capability",
		)
	}
	if err := layoutCallContext(ctx); err != nil {
		return 0, err
	}
	if err := s.begin(false); err != nil {
		s.observeCapability(0, err)
		return 0, err
	}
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
			code, err = 0, ErrExecutorRegistryUnknown
		}
		s.observeCapability(code, err)
	}()
	s.mu.Lock()
	complete := s.unregistered
	s.mu.Unlock()
	if complete {
		completed = true
		return ExecutorCapabilityOK, nil
	}
	select {
	case s.profile.layout.source.slots <- struct{}{}:
		hasSlot = true
	default:
		completed = true
		return 0, ErrSourceBusy
	}
	s.observeRegistryCapacityRecovery()
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return 0, err
	}
	s.mu.Lock()
	// 固定全量坐标始终保留；单Worker的已知成功也不能证明整个执行器已经注销。
	s.cleanupPending = true
	s.mu.Unlock()
	i := &s.identity.description
	keys := []string{d.keys[2], d.keys[3], d.keys[1]}
	args := []any{i.ExecutorID, d.description.WorkerName, i.NodeIdentity, i.StartupID, i.ApplicationName}
	raw, commandErr := s.profile.layout.source.client.Eval(ctx, executorRemoveCapabilityScript, keys, args...).Result()
	if commandErr != nil {
		err = ErrExecutorRegistryUnknown
	} else {
		code, err = parseExecutorCapability(raw)
	}
	completed = true
	return code, err
}

// rotateHeartbeatBindingLocked 业务作用：能力集合变更后使旧未发请求失效，同时保留全局确认修订与未知请求事实。
// 参数说明: 无。
// 返回：已确认身份生成新的私有绑定；没有确认时保持空绑定。调用方必须持有控制锁，不清除pendingHeartbeat。
func (s *executorRegistryState) rotateHeartbeatBindingLocked() {
	if s.confirmedRevision > 0 {
		s.heartbeatBinding = &executorHeartbeatBinding{
			keyspace: s.profile.layout.keyspace,
			identity: s.identity,
			revision: s.confirmedRevision,
		}
	}
}

// heartbeatRetiredLocked 业务作用：拒绝在途撤销之后重发仍包含旧能力的冻结请求，未知结局不能复活退役Worker。
// 参数说明：
// - request：原冻结逻辑请求，Worker列表与本地有界声明比较。
// 返回：包含任一永久退役能力时true；调用方持锁，不修改或丢弃原未决请求。
func (s *executorRegistryState) heartbeatRetiredLocked(request *executorHeartbeatState) bool {
	for declaration := range s.retiredCapabilities {
		for _, worker := range request.description.Workers {
			if worker == declaration.description.WorkerName {
				return true
			}
		}
	}
	return false
}

// parseExecutorCapability 业务作用：只接受完整封闭的单Worker撤销回执，未知字段不能冒充成功清理。
// 参数说明：
// - raw：真实脚本单项响应，不执行任意对象方法。
// 返回：OK为确认撤销，已知拒绝保留类别及ErrExecutorRegistryRejected；其它材料整体返回零值及Unknown。
func parseExecutorCapability(raw any) (ExecutorCapabilityCode, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) != 1 {
		return 0, ErrExecutorRegistryUnknown
	}
	name, ok := fields[0].(string)
	if !ok {
		return 0, ErrExecutorRegistryUnknown
	}
	code, err := ParseExecutorCapabilityCode(name)
	if err != nil {
		return 0, ErrExecutorRegistryUnknown
	}
	if code != ExecutorCapabilityOK {
		return code, ErrExecutorRegistryRejected
	}
	return code, nil
}

// observeCapability 业务作用：记录真实单Worker撤销、未知副作用和固定拒绝，日志不读取Worker或身份材料。
// 参数说明：
// - code：完整已知回执，未知时零值。
// - err：固定调用结局，不输出底层错误正文。
// 返回：固定gate限频，取消不升级ERROR，正常撤销INFO不表示整个执行器或Handler已排干。
func (s *executorRegistryState) observeCapability(code ExecutorCapabilityCode, err error) {
	if err == ErrLayoutContext {
		return
	}
	if err == ErrSourceBusy || err == ErrExecutorRegistryBusy {
		if decision := s.busy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob executor capability removal capacity refused",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_remove_capability",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err != nil {
		index := 0
		reason := "unknown"
		if err == ErrExecutorRegistryRejected {
			index = int(code) - 1
			reason = "identity"
			if code == ExecutorCapabilityStorageMismatch {
				reason = "storage"
			}
		}
		if decision := s.capabilityFailures[index].Failure(); decision.Emit {
			jobLogger.Error(
				"RedisJob executor capability removal refused",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_remove_capability",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.capabilityFailures {
		if decision := s.capabilityFailures[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob executor capability removal receipt recovered",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_remove_capability",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob executor capability removal receipt confirmed",
		"source_id", s.profile.layout.source.id,
		"layout_id", s.profile.layout.id,
		"operation", "executor_remove_capability",
	)
}

// observeCapabilityWithdrawal 业务作用：按固定来源限频记录已退役Worker的再次发布拒绝，不把本地保护当作存储错误。
// 参数说明: 无。
// 返回：锁外WARN，不输出Worker名，也不恢复已退役能力。
func (s *executorRegistryState) observeCapabilityWithdrawal() {
	if decision := s.withdrawal.Failure(); decision.Emit {
		jobLogger.Warn(
			"RedisJob executor retired capability publication refused",
			"source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id,
			"operation", "executor_capability_admission",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
