package namapper_core

import (
	"strconv"
	"time"

	notify "nasa/nanotify-core"
)

// TryNotify 业务作用：对已经确认的真实数据库结果选择唯一通知规则，获冷却许可后才有界构造并立即尝试队列。
// 参数说明：
// - method：原静态目录的实际方法身份，不按请求或错误文本增加单元。
// - outcome：适配器已经确认的十六类固定数据库结果之一。
// - duration：实际数据库活跃时长；流调用方须排除消费者时间，不能传逻辑方法或取池耗时。
// 返回：独立规则选择与入队事实，错误只表示非法调用；满队列、停止、未安装default及冷却不改数据库结果，不执行渠道、日志或后台任务。
func (p *MapperAlertPolicy) TryNotify(method MapperMethod, outcome MapperDatabaseOutcome, duration time.Duration) (MapperAlertDecision, error) {
	if p == nil || p.state == nil {
		return MapperAlertDecision{}, ErrMapperAlertPolicyInvalid
	}
	state := p.state
	elapsed := time.Since(state.started)
	if elapsed < 0 {
		elapsed = 0
	}
	return state.tryNotify(method, outcome, duration, uint64(elapsed/time.Millisecond))
}

// tryNotify 业务作用：按原方法共享慢窗口及固定错误窗口选择一次事件，不在错误通知抑制后回退重复慢通知。
// 参数说明：
// - method：原不可变目录的方法。
// - outcome：已收敛的固定数据库终态。
// - duration：非负数据库活跃时长。
// - now：政策起点后的非负单调毫秒。
// 返回：唯一候选及实际队列结果，控制锁内不构造材料、不访问队列或执行外部方法。
func (s *mapperAlertPolicyState) tryNotify(method MapperMethod, outcome MapperDatabaseOutcome, duration time.Duration, now uint64) (MapperAlertDecision, error) {
	// 先确认原目录权威和真实终态范围，再接触窗口与材料，避免同名外来方法借用原通知权限。
	if method.catalog != s.catalog || method.index < 0 || method.index >= len(s.cells) || outcome < MapperDatabaseOK || outcome > MapperDatabaseOther || duration < 0 {
		return MapperAlertDecision{}, ErrMapperAlertPolicyInvalid
	}
	decision := MapperAlertDecision{Slow: duration >= time.Duration(s.thresholds[method.index])*time.Millisecond}
	config := s.configs[method.index]
	rule := config.SlowSQL
	cell := &s.cells[method.index].slow
	executionError := outcome != MapperDatabaseOK && outcome != MapperDatabaseNotFound && outcome != MapperDatabaseCancelled && outcome != MapperDatabasePanic
	if executionError && config.ExecutionError.Enabled && config.ExecutionError.Route.Valid() {
		// 已启用且接线的执行错误占据唯一优先级，冷却或队列拒绝不能触发第二条慢通知。
		rule = config.ExecutionError
		cell = &s.cells[method.index].errors[outcome-1]
		decision.Event = notify.EventExecutionError
	} else if decision.Slow && rule.Enabled && rule.Route.Valid() {
		decision.Event = notify.EventSlowSQL
	} else {
		return decision, nil
	}
	decision.Selected = true
	if !cell.claimMapperAlert(now, rule.CooldownMilliseconds) {
		return decision, nil
	}
	decision.Allowed = true
	sequence, valid := nextMapperAlertSequence()
	if !valid {
		cell.mu.Lock()
		cell.facts.Saturated = true
		mapperCallAdd(&cell.facts.Exhausted, 1)
		cell.mu.Unlock()
		return decision, nil
	}
	decision.Sequence = sequence
	unix := time.Now().UnixMilli()
	if unix < 0 {
		unix = 0
	}
	declaration := s.catalog.methods[method.index]
	methodName, outcomeName := declaration.Method, outcome.String()
	fields := notify.NotificationFields{
		ID:               "mapper-" + s.fingerprint + "-" + strconv.FormatInt(unix, 10) + "-" + strconv.FormatUint(sequence, 10),
		Event:            decision.Event,
		Severity:         rule.Severity,
		OccurredAtUnixMS: uint64(unix),
		Driver:           declaration.Driver,
		Datasource:       declaration.Datasource,
		Operation:        declaration.Operation,
		Method:           &methodName,
		Duration:         duration,
		Outcome:          outcomeName,
		Slow:             decision.Slow,
	}
	if executionError {
		fields.ErrorKind = &outcomeName
	}
	if rule.IncludeSQL {
		// 只触碰原目录的prepared模板，绑定参数和原始错误不进入通知；未获许可时不构造模板副本。
		// 模板按Mapper字符预算保留完整前缀，不添加后缀；通知构造随后统一清理方向字符。
		text := mapperSlowLogTemplate(declaration.SQLTemplate, rule.MaxSQLCharacters)
		fields.PreparedSQL = &text
	}
	message, err := s.identity.NewNotification(fields)
	if err != nil {
		cell.recordMapperAlert(notify.EnqueueInvalid)
		return decision, nil
	}
	decision.EnqueueOutcome = rule.Route.TrySend(message)
	cell.recordMapperAlert(decision.EnqueueOutcome)
	return decision, nil
}

// claimMapperAlert 业务作用：在固定窗口中先提交许可及抑制事实，输出拥塞、丢弃或停止不归还冷却。
// 参数说明：
// - now：原政策非负单调毫秒。
// - cooldown：原完整规则的有界冷却毫秒。
// 返回：本次许可，计数和上界饱和，无日志、队列或补发工作。
func (s *mapperAlertCell) claimMapperAlert(now, cooldown uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.facts.Saturated = mapperCallAdd(&s.facts.Matched, 1) || s.facts.Saturated
	if cooldown != 0 && s.next > now {
		s.facts.Saturated = mapperCallAdd(&s.facts.Suppressed, 1) || s.facts.Saturated
		return false
	}
	if cooldown != 0 {
		s.next = now + cooldown
		if s.next < now {
			s.next = ^uint64(0)
		}
	}
	s.facts.Saturated = mapperCallAdd(&s.facts.Allowed, 1) || s.facts.Saturated
	return true
}

// recordMapperAlert 业务作用：把实际TrySend结果归入原候选窗口，不把丢弃解释为数据库失败。
// 参数说明：
// - outcome：原具体队列的固定入队结果，非法构造归为Invalid。
// 返回：原固定累计已饱和更新，不在锁内调用队列或通知实现。
func (s *mapperAlertCell) recordMapperAlert(outcome notify.EnqueueOutcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	counter := &s.facts.Invalid
	switch outcome {
	case notify.Enqueued:
		counter = &s.facts.Enqueued
	case notify.EnqueueFull:
		counter = &s.facts.Full
	case notify.EnqueueStopping:
		counter = &s.facts.Stopping
	case notify.EnqueueIgnored:
		counter = &s.facts.Ignored
	}
	s.facts.Saturated = mapperCallAdd(counter, 1) || s.facts.Saturated
}

// nextMapperAlertSequence 业务作用：为本进程各通知政策提供不回绕的事件序号，避免同毫秒不同方法互相覆盖标识。
// 参数说明: 无。
// 返回：下一正序号；耗尽时拒绝，不能据此推断跨进程唯一性或持久去重。
func nextMapperAlertSequence() (uint64, bool) {
	for {
		previous := mapperAlertSequence.Load()
		if previous == ^uint64(0) {
			return 0, false
		}
		if mapperAlertSequence.CompareAndSwap(previous, previous+1) {
			return previous + 1, true
		}
	}
}
