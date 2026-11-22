package job

import (
	"context"
	_ "embed"
	"time"
)

//go:embed lua/executor_heartbeat.lua
var executorHeartbeatScript string

// Heartbeat 业务作用：以冻结逻辑请求和连续修订续期已确认的执行器及Fanout能力，未知结局只能使用同一请求显式重发。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原调用，额度覆盖确认、命令、解释与终态日志真实退出。
// - request：原注册表从最后完整确认形成的不可变请求，不接受描述重建、其它注册表或已被后续确认替代的请求。
// 返回：完整权威时间、服务端观察时仍有效的截止与恰好加一的修订；重放保留原截止。旧本地窗口或新预算已耗尽时仍交付OK持久事实，但返回ErrExecutorAuthorityExpired并永久撤权。已知拒绝先撤权，未知保留唯一请求与清理责任；不自动重发、不建立执行租约或启动心跳循环。
func (r *ExecutorRegistry) Heartbeat(ctx context.Context, request *ExecutorHeartbeat) (result ExecutorHeartbeatResult, err error) {
	if r == nil || r.state == nil {
		return ExecutorHeartbeatResult{}, ErrExecutorRegistry
	}
	if request == nil || request.state == nil {
		return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return ExecutorHeartbeatResult{}, err
	}
	s, h := r.state, request.state
	if err := s.beginHeartbeat(h); err != nil {
		s.observeHeartbeat(ExecutorHeartbeatResult{}, err)
		return ExecutorHeartbeatResult{}, err
	}
	// 心跳与登记、全量注销共用唯一真实操作责任，不能在命令或终态日志未退出时释放。
	defer s.finish()
	hasSlot := false
	defer func() {
		if hasSlot {
			<-s.profile.layout.source.slots
		}
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
			if h.recovery != nil && !sent {
				// 私有恢复在写入授权前异常退出只失去本次控制责任，不能把只读确认制造成持久未知。
				err = ErrHeartbeatLoopUnknown
			} else {
				s.mu.Lock()
				s.pendingHeartbeat, s.cleanupPending = h, true
				s.mu.Unlock()
			}
		}
		expired := s.recheckLiveness()
		if expired {
			if err == nil {
				err = ErrExecutorAuthorityExpired
			} else if err != ErrExecutorAuthorityExpired {
				s.observeAuthorityExpiry()
			}
		}
		if err != nil && !(h.recovery != nil && !sent) {
			// 失败先于诊断发布，使装配宿主能及时协作取消；独立执行器仍按原窗口保留真实退出责任。
			if s.admission != nil {
				s.admission.failed.Store(true)
			}
			s.admission.close()
		}
		s.observeHeartbeat(result, err)
		if !expired && s.recheckLiveness() {
			s.observeAuthorityExpiry()
			if err == nil {
				err = ErrExecutorAuthorityExpired
			}
		}
	}()
	// 现存记录不允许绕过已变化的来源或运行参数声明直接续期，确认失败不发送心跳脚本。
	if err := (&RuntimeProfile{
		state: s.profile,
	}).Confirm(ctx); err != nil {
		completed = true
		return ExecutorHeartbeatResult{}, err
	}
	select {
	case s.profile.layout.source.slots <- struct{}{}:
		hasSlot = true
	default:
		completed = true
		return ExecutorHeartbeatResult{}, ErrSourceBusy
	}
	s.observeRegistryCapacityRecovery()
	// 恢复日志可能耗尽期限，发送前最后复验，并在同一控制锁中保留本次唯一未决请求。
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return ExecutorHeartbeatResult{}, err
	}
	s.mu.Lock()
	if err := s.checkLivenessLocked(time.Now()); err != nil {
		s.mu.Unlock()
		completed = true
		return ExecutorHeartbeatResult{}, err
	}
	if s.heartbeatRetiredLocked(h) {
		s.mu.Unlock()
		completed = true
		return ExecutorHeartbeatResult{}, ErrExecutorCapabilityWithdrawn
	}
	// 恢复候选可能在只读确认期间失效，最终写入授权仍须原控制owner和同一真实新代次完整成立。
	if h.recovery != nil && (h.recovery.request != h || !s.authorizeFanoutRecoveryLocked(h.recovery)) {
		s.mu.Unlock()
		completed = true
		return ExecutorHeartbeatResult{}, ErrFanoutSubscriptionUnavailable
	}
	s.pendingHeartbeat, s.cleanupPending = h, true
	sent = true
	s.mu.Unlock()
	started := time.Now()
	raw, commandErr := s.profile.layout.source.client.Eval(ctx, executorHeartbeatScript, h.keys, h.args...).Result()
	if commandErr != nil {
		err = ErrExecutorHeartbeatUnknown
	} else {
		result, err = parseExecutorHeartbeat(raw, h)
		if h.recovery != nil && (err == nil || err == ErrExecutorHeartbeatRejected) {
			s.mu.Lock()
			// 完整已知回复先于可能异常退出的诊断发布，恢复主控不能把已知拒绝的清理坐标当作Unknown。
			h.recovery.receipt, h.recovery.receiptKnown = result, true
			if err == nil {
				h.recovery.effectiveState = raw.([]any)[4].(string)
			}
			s.mu.Unlock()
		}
		if err == nil {
			s.mu.Lock()
			// 连续完整确认先于本地权威发布，随后使其它旧快照失效；重放不会额外推进服务端修订。
			s.confirmedRevision = result.HeartbeatRevision
			s.confirmedState, _ = h.description.State.WireName()
			if h.recovery != nil {
				// 私有恢复使用同次实际发布状态，冷却期内的续期OK不能伪装成ACTIVE确认。
				s.confirmedState = h.recovery.effectiveState
			}
			s.heartbeatBinding = &executorHeartbeatBinding{
				keyspace: s.profile.layout.keyspace,
				identity: s.identity,
				revision: result.HeartbeatRevision,
			}
			s.pendingHeartbeat = nil
			err = s.adoptLivenessLocked(started, result.ExpireAt-result.RedisNow, result.HeartbeatRevision)
			s.mu.Unlock()
		} else if err == ErrExecutorHeartbeatRejected {
			// 已知失权、过期或保护拒绝必须先关闭新登记，日志不能延迟撤权，也不能把旧截止当作新授权。
			s.mu.Lock()
			s.admission.close()
			s.withdrawn = true
			s.mu.Unlock()
		}
	}
	completed = true
	return result, err
}

// beginHeartbeat 业务作用：串行取得原私有心跳权威并保留未决请求的唯一性，不能用新载荷替换不确定逻辑请求。
// 参数说明：
// - request：原注册表冻结的请求，包含最后确认修订及已确认Worker集合。
// 返回：取得操作责任为nil；撤权、活动操作、来源重绑、未确认登记或另一未决请求均拒绝且不发送命令。
func (s *executorRegistryState) beginHeartbeat(request *executorHeartbeatState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkLivenessLocked(time.Now()); err != nil {
		return err
	}
	if s.active {
		return ErrExecutorRegistryBusy
	}
	if s.heartbeatRetiredLocked(request) {
		// 撤销意图已经先行发布，即使旧请求结局未知也不能带原能力集合重新发送。
		return ErrExecutorCapabilityWithdrawn
	}
	if s.pendingHeartbeat != nil && s.pendingHeartbeat != request {
		return ErrExecutorHeartbeatPending
	}
	if request.binding != s.heartbeatBinding || request.binding == nil || request.binding.keyspace != s.profile.layout.keyspace || request.binding.identity != s.identity || request.description.ExpectedRevision != s.confirmedRevision {
		return ErrExecutorHeartbeatInput
	}
	if s.registrationUncertain {
		return ErrExecutorHeartbeatUnconfirmed
	}
	s.active = true
	return nil
}

// parseExecutorHeartbeat 业务作用：按冻结预期修订解释完整心跳事实，重放只能沿用仍有效的原窗口，不能凭任意成功形状获得新权威。
// 参数说明：
// - raw：真实脚本原始响应，不执行其中任意对象方法。
// - request：本次不可变预期修订和失效时长。
// 返回：成功必须恰好推进一次、截止晚于观察时刻且剩余不超过冻结窗口；私有恢复还须第五项实际ACTIVE或FANOUT_UNREADY。已知拒绝保留类别，STALE_AUTHORITY提供不同于原预期的修订，其它材料整体拒绝为零结果。
func parseExecutorHeartbeat(raw any, request *executorHeartbeatState) (ExecutorHeartbeatResult, error) {
	fields, ok := raw.([]any)
	maximumFields := 4
	if request.recovery != nil {
		maximumFields = 5
	}
	if !ok || len(fields) == 0 || len(fields) > maximumFields {
		return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
	}
	name, ok := fields[0].(string)
	if !ok {
		return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
	}
	code, err := ParseExecutorHeartbeatCode(name)
	if err != nil {
		return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
	}
	result := ExecutorHeartbeatResult{
		Code: code,
	}
	if code == ExecutorHeartbeatStaleAuthority {
		if len(fields) != 2 {
			return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
		}
		revision, err := executorHeartbeatInteger(fields[1])
		if err != nil || revision == request.description.ExpectedRevision {
			return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
		}
		result.HeartbeatRevision = revision
		return result, ErrExecutorHeartbeatRejected
	}
	if code != ExecutorHeartbeatOK {
		if len(fields) != 1 {
			return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
		}
		return result, ErrExecutorHeartbeatRejected
	}
	if len(fields) != maximumFields {
		return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
	}
	if request.recovery != nil {
		state, ok := fields[4].(string)
		if !ok || state != "ACTIVE" && state != "FANOUT_UNREADY" {
			return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
		}
	}
	var values [3]int64
	for index := range values {
		value, err := executorHeartbeatInteger(fields[index+1])
		if err != nil {
			return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
		}
		values[index] = value
	}
	if values[1] <= values[0] || values[1]-values[0] > request.expiry || request.description.ExpectedRevision >= MaxPersistentInteger || values[2] != request.description.ExpectedRevision+1 {
		return ExecutorHeartbeatResult{}, ErrExecutorHeartbeatUnknown
	}
	result.RedisNow, result.ExpireAt, result.HeartbeatRevision = values[0], values[1], values[2]
	return result, nil
}

// executorHeartbeatInteger 业务作用：限制心跳权威数字的解析工作与共同精确范围，拒绝非规范或非正数值。
// 参数说明：
// - raw：真实回复中的一个字段，只接受有界规范字符串。
// 返回：正精确整数；其它输入固定Unknown，不输出原始材料。
func executorHeartbeatInteger(raw any) (int64, error) {
	text, ok := raw.(string)
	if !ok || len(text) == 0 || len(text) > 16 {
		return 0, ErrExecutorHeartbeatUnknown
	}
	value, err := runRecordInteger(text)
	if err != nil || value <= 0 {
		return 0, ErrExecutorHeartbeatUnknown
	}
	return value, nil
}
