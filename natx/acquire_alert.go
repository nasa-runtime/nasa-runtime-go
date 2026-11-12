package natx

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	notify "nasa/nanotify-core"
)

var ErrConnectionAcquireAlertInvalid = errors.New("natx: invalid connection acquire alert policy")

type ConnectionAcquireAlertConfig struct {
	Route                notify.AlertRoute
	Identity             notify.NotificationIdentity
	Severity             notify.Severity
	CooldownMilliseconds uint64
	Purposes             []ConnectionPurpose
}

// ConnectionAcquireAlertPolicy 是启动期有界通知声明，复制不改变原路由或部署身份，零值停用。
type ConnectionAcquireAlertPolicy struct {
	state *connectionAcquireAlertPolicyState
}

type connectionAcquireAlertPolicyState struct {
	route    notify.AlertRoute
	identity notify.NotificationIdentity
	severity notify.Severity
	cooldown uint64
	purposes [4]bool
}

type ConnectionAcquireAlertSnapshot struct {
	Source     SourceIdentity
	Matched    uint64
	Allowed    uint64
	Suppressed uint64
	Enqueued   uint64
	Full       uint64
	Stopping   uint64
	Ignored    uint64
	Invalid    uint64
	Saturated  bool
}

type connectionAcquireAlertState struct {
	mu          sync.Mutex
	policy      connectionAcquireAlertPolicyState
	source      SourceIdentity
	driver      string
	fingerprint string
	started     time.Time
	next        uint64
	sequence    uint64
	facts       ConnectionAcquireAlertSnapshot
}

// NewConnectionAcquireAlertPolicy 业务作用：冻结取池超时的具体队列、部署身份、严重度和有限用途，不允许热路径任意回调。
// 参数说明：
// - config：有效原路由与已构造身份、四种严重度之一、单来源共享冷却毫秒及1至4个唯一用途；零冷却允许每次命中。
// 返回：不可变政策；零路由、零身份、未知严重度或用途、空集合及重复用途拒绝，不访问数据库、渠道或日志。
func NewConnectionAcquireAlertPolicy(config ConnectionAcquireAlertConfig) (ConnectionAcquireAlertPolicy, error) {
	if !config.Route.Valid() || config.Severity > notify.SeverityCritical || len(config.Purposes) == 0 || len(config.Purposes) > 4 {
		return ConnectionAcquireAlertPolicy{}, ErrConnectionAcquireAlertInvalid
	}
	if _, err := config.Identity.Fields(); err != nil {
		return ConnectionAcquireAlertPolicy{}, ErrConnectionAcquireAlertInvalid
	}
	state := &connectionAcquireAlertPolicyState{
		route:    config.Route,
		identity: config.Identity,
		severity: config.Severity,
		cooldown: config.CooldownMilliseconds,
	}
	for _, purpose := range config.Purposes {
		if purpose < ConnectionPurposeMapper || purpose > ConnectionPurposeDirect || state.purposes[purpose-1] {
			return ConnectionAcquireAlertPolicy{}, ErrConnectionAcquireAlertInvalid
		}
		state.purposes[purpose-1] = true
	}
	return ConnectionAcquireAlertPolicy{state: state}, nil
}

// bindConnectionAcquireAlert 业务作用：把已冻结政策绑定实际原来源，在探测池之前裁决后端资格并准备固定身份。
// 参数说明：
// - policy：构造时捕获的不可变声明，零值保持停用。
// - source：当前构造来源的固定名称和实际驱动，代际在原来源交付前补齐。
// 返回：原来源独立冷却与计数单元；不支持的实际驱动拒绝，不安装全局状态或启动任务。
func bindConnectionAcquireAlert(policy ConnectionAcquireAlertPolicy, source SourceIdentity) (*connectionAcquireAlertState, error) {
	if policy.state == nil {
		return nil, nil
	}
	driver, valid := connectionMetricDriver(source.Driver)
	if !valid {
		return nil, ErrConnectionAcquireAlertInvalid
	}
	identity, _ := policy.state.identity.Fields()
	// 指纹只保留固定长度，末尾的代际、时间和序号不会被长实例文本挤出消息ID边界。
	fingerprint := sha256.Sum256([]byte(identity.Instance + "\x00" + driver + "\x00" + source.Name))
	return &connectionAcquireAlertState{
		policy:      *policy.state,
		source:      source,
		driver:      driver,
		fingerprint: hex.EncodeToString(fingerprint[:16]),
		started:     time.Now(),
		facts:       ConnectionAcquireAlertSnapshot{Source: source},
	}, nil
}

// notifyAcquireTimeout 业务作用：在真实SDK超时终点后按原来源共享冷却非阻塞生产通知，不把队列结果变成SQL错误。
// 参数说明：
// - purpose：实际取池调用的固定用途，事务连接槽不进入此路径。
// - elapsed：已经冻结的SDK等待时长，不含构造通知、SQL、清理或日志。
// 返回：只更新固定事实并尝试原有界队列，不调用渠道、日志、宿主context或创建后台任务。
func (s *connectionAcquireAlertState) notifyAcquireTimeout(purpose ConnectionPurpose, elapsed time.Duration) {
	if purpose < ConnectionPurposeMapper || purpose > ConnectionPurposeDirect || !s.policy.purposes[purpose-1] {
		return
	}
	now := time.Since(s.started)
	if now < 0 {
		now = 0
	}
	sequence, allowed := s.claim(uint64(now / time.Millisecond))
	if !allowed {
		return
	}
	unix := time.Now().UnixMilli()
	if unix < 0 {
		unix = 0
	}
	errorKind, purposeName := "timeout", purpose.String()
	message, err := s.policy.identity.NewNotification(notify.NotificationFields{
		ID:               "acquire-" + s.fingerprint + "-" + strconv.FormatUint(s.source.Generation, 10) + "-" + strconv.FormatInt(unix, 10) + "-" + strconv.FormatUint(sequence, 10),
		Event:            notify.EventAcquireTimeout,
		Severity:         s.policy.severity,
		OccurredAtUnixMS: uint64(unix),
		Driver:           s.driver,
		Datasource:       s.source.Name,
		Operation:        "acquire",
		Purpose:          &purposeName,
		Duration:         elapsed,
		Outcome:          "timeout",
		ErrorKind:        &errorKind,
	})
	outcome := notify.EnqueueInvalid
	if err == nil {
		outcome = s.policy.route.TrySend(message)
	}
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
	s.facts.Saturated = connectionWaitLogAdd(counter) || s.facts.Saturated
}

// claim 业务作用：在原来源固定短锁内先提交冷却和唯一序号，再允许构造或入队，拥塞不能归还许可。
// 参数说明：
// - now：本来源起点后的非负单调毫秒，所有用途共享同一窗口。
// 返回：许可序号及true，冷却或序号耗尽时false；计数及上界饱和，不循环、等待或定时补发。
func (s *connectionAcquireAlertState) claim(now uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.facts.Saturated = connectionWaitLogAdd(&s.facts.Matched) || s.facts.Saturated
	if s.policy.cooldown != 0 && s.next > now {
		s.facts.Saturated = connectionWaitLogAdd(&s.facts.Suppressed) || s.facts.Saturated
		return 0, false
	}
	if s.sequence == ^uint64(0) {
		// 序号耗尽后不再产生可能重复的本来源事件ID，不能回绕为新窗口中的首条通知。
		s.facts.Saturated = true
		return 0, false
	}
	if s.policy.cooldown != 0 {
		s.next = now + s.policy.cooldown
		if s.next < now {
			s.next = ^uint64(0)
		}
	}
	s.sequence++
	s.facts.Saturated = connectionWaitLogAdd(&s.facts.Allowed) || s.facts.Saturated
	return s.sequence, true
}

// AcquireAlertState 业务作用：观察原来源的固定超时通知事实，不从公开描述重建政策或取得队列关闭权。
// 参数说明: 无。
// 返回：启用时的独立快照及true，未配置为false；零来源拒绝，来源关闭后仍可读取真实终态。
func (s *Source) AcquireAlertState() (ConnectionAcquireAlertSnapshot, bool, error) {
	if s == nil || s.state == nil {
		return ConnectionAcquireAlertSnapshot{}, false, ErrSourceInvalid
	}
	alert := s.state.acquireAlert
	if alert == nil {
		return ConnectionAcquireAlertSnapshot{}, false, nil
	}
	alert.mu.Lock()
	defer alert.mu.Unlock()
	return alert.facts, true, nil
}

// String 业务作用：避免格式化展开通知路由、部署身份或用途声明。
// 参数说明: 无。
// 返回：固定类型名称。
func (p ConnectionAcquireAlertPolicy) String() string {
	return "natx.ConnectionAcquireAlertPolicy"
}

// GoString 业务作用：详细格式化同样隐藏原政策和身份材料。
// 参数说明: 无。
// 返回：固定类型名称。
func (p ConnectionAcquireAlertPolicy) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志递归展开原队列或部署身份。
// 参数说明: 无。
// 返回：固定类型文本。
func (p ConnectionAcquireAlertPolicy) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
