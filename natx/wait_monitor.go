package natx

import "context"

type ConnectionWaitMonitor struct {
	state *connectionWaitMonitorState
}

type connectionWaitMonitorState struct {
	source   Source
	observer ConnectionWaitObserver
	policy   ConnectionWaitLogPolicy
	log      bool
}

// NewConnectionWaitMonitor 业务作用：显式绑定原来源、完整等待统计与可选日志政策，使实际SDK获取按同一完成事实记录。
// 参数说明：
// - source：承担实际连接、事务或会话责任的原Source，观察器不取得其关闭权。
// - observer：属于原Source的完整统计域，不能用同名新来源的域替代。
// - policy：可选原Source日志政策，nil只记录完整统计，不创建默认日志政策或窗口。
// 返回：冻结原值句柄的监测入口；任一身份不符整体拒绝，不取池、不安装全局状态或启动后台工作。
func NewConnectionWaitMonitor(source *Source, observer *ConnectionWaitObserver, policy *ConnectionWaitLogPolicy) (*ConnectionWaitMonitor, error) {
	// 原统计和可选日志权限必须同时属于实际来源，名称或公开代际不能拼接控制域。
	if source == nil || source.state == nil || observer.ValidateSource(source) != nil {
		return nil, ErrConnectionWaitObservationInvalid
	}
	state := &connectionWaitMonitorState{
		source:   *source,
		observer: *observer,
	}
	if policy != nil {
		if policy.ValidateSource(source) != nil {
			return nil, ErrConnectionWaitObservationInvalid
		}
		state.policy, state.log = *policy, true
	}
	return &ConnectionWaitMonitor{state: state}, nil
}

// ValidateSource 业务作用：让显式使用者复验监测入口仍绑定实际原Source，避免同名重建来源复用旧统计。
// 参数说明：
// - source：本次业务实际使用的原来源，复制句柄合法。
// 返回：同一原私有来源时成功，nil、零值或同名新来源拒绝；来源关闭不抹去已受理调用责任。
func (m *ConnectionWaitMonitor) ValidateSource(source *Source) error {
	if m == nil || m.state == nil || source == nil || source.state != m.state.source.state {
		return ErrConnectionWaitObservationInvalid
	}
	return nil
}

// WithConnection 业务作用：在原普通连接SDK获取边界记录完整统计，并在原清理责任内选择可选等待日志。
// 参数说明：
// - ctx：取池、业务与清理共用的原预算，不接受已有SQL作用域。
// - purpose：四个固定取池用途之一。
// - action：可选等待日志结束后执行的原普通连接正文，必须等待全部SQL与defer。
// 返回：原取池报告和原借用结果，统计先于后续SQL及日志完成，失败或取消不提前释放Source责任。
func (m *ConnectionWaitMonitor) WithConnection(ctx context.Context, purpose ConnectionPurpose, action func(context.Context, *Connection) error) (report ConnectionAcquireReport, err error) {
	if m == nil || m.state == nil {
		return report, ErrConnectionWaitObservationInvalid
	}
	if action == nil {
		return report, ErrInvalidCall
	}
	state := m.state
	err = state.source.withConnectionReport(ctx, purpose, &report, state.observer.state, nil, func(ctx context.Context, connection *Connection) error {
		if err := state.observe(ctx, report); err != nil {
			return err
		}
		return action(ctx, connection)
	})
	return report, err
}

// WithSession 业务作用：在真实独占会话取池边界记录完整等待，保留原物理退役及首次关闭证据。
// 参数说明：
// - ctx：取池、会话、可选日志与退役共用的原预算。
// - purpose：四个固定取池用途之一，不表示业务锁等待。
// - action：原清理证据及可选等待日志完成后执行的同步会话正文，须等待全部动作与defer。
// 返回：原报告和原会话结果，后续物理关闭失败不改写获取成功，原Source保护和清理责任保持。
func (m *ConnectionWaitMonitor) WithSession(ctx context.Context, purpose ConnectionPurpose, action func(context.Context, *Session) error) (report ConnectionAcquireReport, err error) {
	if m == nil || m.state == nil {
		return report, ErrConnectionWaitObservationInvalid
	}
	if action == nil {
		return report, ErrInvalidCall
	}
	state := m.state
	err = state.source.withSessionReport(ctx, purpose, &report, state.observer.state, nil, func(ctx context.Context, session *Session) error {
		if err := state.observe(ctx, report); err != nil {
			return err
		}
		return action(ctx, session)
	})
	return report, err
}

// Run 业务作用：在原REQUIRED事务外层真实取池边界记录完整等待，同源嵌套保留原事务且不增加获取样本。
// 参数说明：
// - ctx：取池、事务、可选日志及收尾共用的原预算，嵌套须传递原事务context。
// - purpose：四个固定取池用途之一，不代表事务容量排队。
// - action：BEGIN及原回滚责任登记后、可选等待日志结束才执行的同步事务正文。
// 返回：原报告和原事务裁决，成功获取不证明BEGIN或提交成功，异常保持原回滚及驱动清理路径。
func (m *ConnectionWaitMonitor) Run(ctx context.Context, purpose ConnectionPurpose, action func(context.Context) error) (report ConnectionAcquireReport, err error) {
	if m == nil || m.state == nil {
		return report, ErrConnectionWaitObservationInvalid
	}
	if action == nil {
		return report, ErrInvalidCall
	}
	state := m.state
	err = state.source.runWithAcquireReport(ctx, purpose, &report, state.observer.state, nil, func(ctx context.Context) error {
		if err := state.observe(ctx, report); err != nil {
			return err
		}
		return action(ctx)
	})
	return report, err
}

// observe 业务作用：只在原作用域准备完成后处理可选日志，完整等待统计已经在SDK终点发布。
// 参数说明：
// - ctx：原SQL作用域与任务上下文。
// - report：同一次真实取池报告，嵌套未取池为零值。
// 返回：原日志许可验证结果，不追加计时或统计；异常由原连接、会话或事务栈收尾。
func (s *connectionWaitMonitorState) observe(ctx context.Context, report ConnectionAcquireReport) error {
	if !s.log {
		return nil
	}
	return observeConnectionAcquireWait(ctx, &s.source, &s.policy, report)
}

// Snapshot 业务作用：交付本入口显式绑定的完整统计，不把日志许可或业务SQL当作所有获取事实。
// 参数说明: 无。
// 返回：五个独立快照，包含同一observer的其它显式使用者；零值监测入口拒绝，不访问数据库。
func (m *ConnectionWaitMonitor) Snapshot() ([]ConnectionWaitSnapshot, error) {
	if m == nil || m.state == nil {
		return nil, ErrConnectionWaitObservationInvalid
	}
	return m.state.observer.Snapshot()
}

// Rejections 业务作用：读取本入口同一原观察域的固定拒绝事实，不把获取失败或SQL错误混入七类门禁。
// 参数说明: 无。
// 返回：七个独立快照，含显式共享observer的其它调用；零监测入口拒绝，不读取数据库或重建来源。
func (m *ConnectionWaitMonitor) Rejections() ([]ConnectionRejectionSnapshot, error) {
	if m == nil || m.state == nil {
		return nil, ErrConnectionRejectionInvalid
	}
	return m.state.observer.Rejections()
}

// RejectionMetricsSource 业务作用：为本入口实际使用的原拒绝观察域提供独立固定Reader，避免按同名来源另建统计。
// 参数说明：
// - config：拒绝族的完整目录及标签预算，Observers必须为空，由本入口提供原观察域。
// 返回：仅绑定本原观察域的Reader；零入口或外部目录声明拒绝，不取池、不登记全局名称或取得来源关闭权。
func (m *ConnectionWaitMonitor) RejectionMetricsSource(config ConnectionRejectionMetricsConfig) (*ConnectionRejectionMetricsSource, error) {
	if m == nil || m.state == nil || len(config.Observers) != 0 {
		return nil, ErrConnectionRejectionInvalid
	}
	observer := m.state.observer
	config.Observers = []*ConnectionWaitObserver{&observer}
	return NewConnectionRejectionMetricsSource(config)
}

// MetricsSource 业务作用：为当前原来源的完整等待域建立固定指标Reader，调用方无需取得或重建内部观察句柄。
// 参数说明：
// - config：固定目录和标签域预算，Observers必须为空，不能用外部来源覆盖本入口的原绑定。
// 返回：仅包含本监测入口原观察域的独立Reader；零值或外部目录声明拒绝，不取池或取得Source关闭权。
func (m *ConnectionWaitMonitor) MetricsSource(config ConnectionWaitMetricsConfig) (*ConnectionWaitMetricsSource, error) {
	if m == nil || m.state == nil || len(config.Observers) != 0 {
		return nil, ErrConnectionWaitMetricsInvalid
	}
	// 只能从已经绑定的真实观察域生成目录，不能把调用方同名来源或另一组统计拼进该入口。
	observer := m.state.observer
	config.Observers = []*ConnectionWaitObserver{&observer}
	return NewConnectionWaitMetricsSource(config)
}

// String 业务作用：格式化监测入口时隐藏来源、政策及内部完整统计。
// 参数说明: 无。
// 返回：固定类型标识，不读取业务或连接材料。
func (m ConnectionWaitMonitor) String() string {
	return "natx.ConnectionWaitMonitor"
}

// GoString 业务作用：详细格式化也保持监测入口的原来源权限不透明。
// 参数说明: 无。
// 返回：与普通格式化相同的固定类型标识。
func (m ConnectionWaitMonitor) GoString() string {
	return m.String()
}
