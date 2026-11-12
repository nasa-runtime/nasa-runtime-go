package nanotify_core

import "log/slog"

// NotificationIdentityFields 是启动期部署归属，不承载数据库来源权限或渠道鉴权材料。
type NotificationIdentityFields struct {
	Service     string
	Instance    string
	Environment *string
	Cluster     *string
}

// NotificationIdentity 让不同事件共享同一份有界只读部署身份，不自动读取环境或生成实例标识。
type NotificationIdentity struct {
	state *notificationIdentityState
}

type notificationIdentityState struct {
	fields NotificationIdentityFields
}

// NewNotificationIdentity 业务作用：在通知政策装配时冻结部署归属，避免后续事件从不同可变来源拼接身份。
// 参数说明：
// - fields：宿主显式提供的服务、实例及可选环境、集群；允许空文本，不能放入凭据。
// 返回：按每字段128个Unicode字符清理并独立保留的身份，nil与空可选值有别；保留前缀中的非法UTF-8拒绝，不读取全局状态或执行I/O。
func NewNotificationIdentity(fields NotificationIdentityFields) (NotificationIdentity, error) {
	bounded, err := NewNotification(NotificationFields{
		Service:     fields.Service,
		Instance:    fields.Instance,
		Environment: fields.Environment,
		Cluster:     fields.Cluster,
	})
	if err != nil {
		return NotificationIdentity{}, err
	}
	frozen := bounded.state.fields
	return NotificationIdentity{state: &notificationIdentityState{fields: NotificationIdentityFields{
		Service:     frozen.Service,
		Instance:    frozen.Instance,
		Environment: frozen.Environment,
		Cluster:     frozen.Cluster,
	}}}, nil
}

// Fields 业务作用：为明确的通知装配读取原部署归属，不把可选指针的修改权交给共享调用方。
// 参数说明: 无。
// 返回：字段值及独立可选指针；零身份拒绝，显式读取不代表可以把材料写入普通诊断。
func (i NotificationIdentity) Fields() (NotificationIdentityFields, error) {
	if i.state == nil {
		return NotificationIdentityFields{}, ErrInvalid
	}
	fields := i.state.fields
	for _, value := range []**string{
		&fields.Environment,
		&fields.Cluster,
	} {
		if *value != nil {
			text := **value
			*value = &text
		}
	}
	return fields, nil
}

// NewNotification 业务作用：将原部署身份固定到本次事件，再沿统一消息边界冻结其它事件字段。
// 参数说明：
// - fields：本次事件内容，四个部署身份字段由本身份覆盖，其余仍须满足原消息规则。
// 返回：同一部署归属的独立只读通知；零身份、非法事件、严重度、时长或其它保留文本拒绝，不发送或改变业务结果。
func (i NotificationIdentity) NewNotification(fields NotificationFields) (Notification, error) {
	if i.state == nil {
		return Notification{}, ErrInvalid
	}
	identity := i.state.fields
	// 身份来自原冻结声明，事件调用方不能用同名字段切换服务或实例归属。
	fields.Service = identity.Service
	fields.Instance = identity.Instance
	fields.Environment = identity.Environment
	fields.Cluster = identity.Cluster
	return NewNotification(fields)
}

// String 业务作用：避免普通格式化展开部署身份材料。
// 参数说明: 无。
// 返回：固定类型名称。
func (i NotificationIdentity) String() string {
	return "nanotify_core.NotificationIdentity"
}

// GoString 业务作用：在详细格式化中保持原部署归属私有。
// 参数说明: 无。
// 返回：固定类型名称。
func (i NotificationIdentity) GoString() string {
	return i.String()
}

// LogValue 业务作用：使结构化日志只取得身份类型，不自动展开服务或实例字段。
// 参数说明: 无。
// 返回：固定类型文本，不读取环境或渠道。
func (i NotificationIdentity) LogValue() slog.Value {
	return slog.StringValue(i.String())
}
