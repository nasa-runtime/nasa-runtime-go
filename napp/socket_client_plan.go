package napp

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"nasa/naws"
)

const (
	maxSocketClients       = 64
	maxSocketClientEvents  = 256
	maxSocketClientBuffers = 256 << 20
	maxSocketClientToken   = 16 << 10
)

var (
	ErrSocketClientPlan           = errors.New("napp: invalid outbound client plan")
	ErrSocketClientSecret         = errors.New("napp: outbound client credential unavailable")
	ErrSocketClientAuthentication = errors.New("napp: outbound client initial authentication failed")
	ErrSocketClientReadiness      = errors.New("napp: critical outbound client lost authentication before admission")
	ErrSocketClientExited         = errors.New("napp: critical outbound client owner exited")
)

// SocketClientSpec 声明一条应用独占的原生 TCP 出站连接。零值容量和期限使用组件默认值。
type SocketClientSpec struct {
	Address        string
	Endpoint       string
	DeviceID       string
	Version        string
	TokenSecret    string
	ConnectTimeout time.Duration
	ReconnectMin   time.Duration
	ReconnectMax   time.Duration
	QueueCapacity  int
	MaxFrameBytes  int
	AutoReconnect  bool
	Critical       bool
}

// SocketClientsOptions 固定初始化器身份、直接依赖及每条连接的协议处理能力。
type SocketClientsOptions struct {
	Name          string
	Requires      []string
	Config        *ConfigSnapshot
	Clients       map[string]SocketClientSpec
	EventHandlers map[string]map[string]naws.ClientEventCallback
}

type socketClientPlan struct {
	name     string
	spec     SocketClientSpec
	secretID string
	handlers map[string]naws.ClientEventCallback
}

// NewSocketClientsInitializer 业务作用：构造可由 Service 接管的命名出站计划，每个应用创建独立的实际会话。
// 参数说明：
// - options：初始化器身份、显式依赖、已绑定凭据的配置代次、连接定义和固定事件处理器。
// 返回：完成静态校验的 Hosted 初始化器；无网络副作用。所有命名连接均须实际首连认证成功。
func NewSocketClientsInitializer(options SocketClientsOptions) (Initializer, error) {
	plans, err := freezeSocketClientPlans(options.Clients, true)
	if err != nil {
		return Initializer{}, err
	}
	return socketClientsInitializer(options.Name, options.Requires, options.Config, plans, options.EventHandlers)
}

// socketClientsInitializer 业务作用：为 Go 声明或配置快照创建同一 Service 装配入口。
// 参数说明：
// - name：固定初始化器名称，空值使用 ws-clients。
// - requires：使用初始化器目录的直接依赖。
// - config：为计划认证提供同代材料的快照。
// - plans：完整校验且按名称排序的实际连接定义。
// - handlers：本次要冻结的回调目录。
// 返回：可重复用于创建独立应用的 Hosted 声明；身份或回调非法时拒绝。
func socketClientsInitializer(name string, requires []string, config *ConfigSnapshot, plans []socketClientPlan, handlers map[string]map[string]naws.ClientEventCallback) (Initializer, error) {
	if name == "" {
		name = "ws-clients"
	}
	if !validInitializerName(name) {
		return Initializer{}, ErrSocketClientPlan
	}
	registered, err := freezeSocketClientHandlers(plans, handlers)
	if err != nil {
		return Initializer{}, err
	}
	if config != nil {
		// 在工厂运行前固定同代快照，避免宿主重赋公开变量切换认证材料来源。
		frozen := *config
		config = &frozen
	}
	return Initializer{
		Name:     name,
		Kind:     HostedInitializer,
		Requires: append([]string(nil), requires...),
		Factory: func(context.Context, *Scope) (*InitializerInstance, error) {
			owner := &socketClientsOwner{
				plans:  registered,
				config: config,
			}
			return &InitializerInstance{Initialize: owner.prepare}, nil
		},
	}, nil
}

// freezeSocketClientPlans 业务作用：在拨号前验证全部连接身份、总缓冲额度和凭据引用。
// 参数说明：
// - clients：待冻结的命名连接。
// - defaults：Go 声明的零值字段是否采用默认值；配置已区分缺失与显式零值。
// 返回：按名称排序的固定计划；任一项非法时拒绝整组。
func freezeSocketClientPlans(clients map[string]SocketClientSpec, defaults bool) ([]socketClientPlan, error) {
	if len(clients) > maxSocketClients {
		return nil, ErrSocketClientPlan
	}
	plans := make([]socketClientPlan, 0, len(clients))
	var buffers int64
	for name, spec := range clients {
		if defaults {
			spec = defaultSocketClientSpec(spec)
		}
		if !validSocketClientSpec(spec) || !validSocketClientName(name) {
			return nil, ErrSocketClientPlan
		}
		buffers += int64(spec.QueueCapacity) * int64(spec.MaxFrameBytes)
		if buffers > maxSocketClientBuffers {
			// 单连接容量合法也不能绕过进程内这组命名连接的累计发送额度。
			return nil, ErrSocketClientPlan
		}
		secretID, hasSecret := strings.CutPrefix(spec.TokenSecret, "secret://")
		if spec.TokenSecret != "" && (!hasSecret || !validApplicationSecretID(secretID)) {
			// 配置只能引用原材料目录，禁止把明文或新的外部来源当成凭据。
			return nil, ErrSocketClientPlan
		}
		plans = append(plans, socketClientPlan{
			name:     name,
			spec:     spec,
			secretID: secretID,
		})
	}
	sort.Slice(plans, func(i, j int) bool {
		return plans[i].name < plans[j].name
	})
	return plans, nil
}

// freezeSocketClientHandlers 业务作用：为一份计划冻结当前注册的业务处理器，保持原计划可供独立应用重复使用。
// 参数说明：
// - plans：已冻结的启用连接目录。
// - handlers：按客户端名和事件名配置的同步处理器。
// 返回：全部有效时交付独立副本；缺席、禁用或超量的登记统一拒绝。
func freezeSocketClientHandlers(plans []socketClientPlan, handlers map[string]map[string]naws.ClientEventCallback) ([]socketClientPlan, error) {
	if len(handlers) > len(plans) {
		return nil, ErrSocketClientPlan
	}
	if len(handlers) == 0 {
		return plans, nil
	}
	registered := append([]socketClientPlan(nil), plans...)
	matched := 0
	for index := range registered {
		entry := &registered[index]
		events, found := handlers[entry.name]
		if !found {
			continue
		}
		if len(events) > maxSocketClientEvents {
			return nil, ErrSocketClientPlan
		}
		matched++
		entry.handlers = make(map[string]naws.ClientEventCallback, len(events))
		for event, handler := range events {
			if !validSocketClientName(event) || handler == nil {
				return nil, ErrSocketClientPlan
			}
			entry.handlers[event] = handler
		}
	}
	if matched != len(handlers) {
		return nil, ErrSocketClientPlan
	}
	return registered, nil
}

// defaultSocketClientSpec 业务作用：为 Go 声明或缺省配置提供相同的初始协议字段、时钟和容量。
// 参数说明：
// - spec：可能使用零值占位的出站定义。
// 返回：已填充默认项的定义；约束仍由完整校验复核。
func defaultSocketClientSpec(spec SocketClientSpec) SocketClientSpec {
	if spec.Endpoint == "" {
		spec.Endpoint = "/ws"
	}
	if spec.Version == "" {
		spec.Version = "1.0"
	}
	if spec.ConnectTimeout == 0 {
		spec.ConnectTimeout = 5 * time.Second
	}
	if spec.ReconnectMin == 0 {
		spec.ReconnectMin = 200 * time.Millisecond
	}
	if spec.ReconnectMax == 0 {
		spec.ReconnectMax = 5 * time.Second
	}
	if spec.QueueCapacity == 0 {
		spec.QueueCapacity = 256
	}
	if spec.MaxFrameBytes == 0 {
		spec.MaxFrameBytes = 65536
	}
	return spec
}

// validSocketClientSpec 业务作用：确保原生出站定义可由客户端的协议和本地有界队列承载。
// 参数说明：
// - spec：已明确缺省值的单连接定义。
// 返回：身份字段、时钟和实际容量均在支持范围内时为 true。
func validSocketClientSpec(spec SocketClientSpec) bool {
	if spec.Address == "" || strings.Contains(spec.Address, "@") || strings.Contains(spec.Address, "://") {
		return false
	}
	for _, value := range []string{spec.Address, spec.Endpoint, spec.DeviceID, spec.Version} {
		if len(value) > 512 || !utf8.ValidString(value) {
			return false
		}
	}
	return spec.ConnectTimeout >= time.Millisecond && spec.ConnectTimeout <= 5*time.Minute &&
		spec.ReconnectMin >= time.Millisecond && spec.ReconnectMin <= spec.ReconnectMax && spec.ReconnectMax <= time.Minute &&
		spec.QueueCapacity >= 1 && spec.QueueCapacity <= 4096 && spec.MaxFrameBytes >= 1 && spec.MaxFrameBytes <= 16<<20
}

// validSocketClientName 业务作用：为资源和事件保留相同的有界 UTF-8 身份，避免生成不安全的控制字符名称。
// 参数说明：
// - name：原连接名或事件名。
// 返回：按资源目录语法合法且不超过 128 字节时为 true。
func validSocketClientName(name string) bool {
	return len(name) <= 128 && validResourceName(name)
}
