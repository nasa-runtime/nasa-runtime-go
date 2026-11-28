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
	if options.Name == "" {
		options.Name = "ws-clients"
	}
	if !validInitializerName(options.Name) {
		return Initializer{}, ErrSocketClientPlan
	}
	plans, err := freezeSocketClientPlans(options)
	if err != nil {
		return Initializer{}, err
	}
	config := options.Config
	if config != nil {
		// 在工厂运行前固定同代快照，避免宿主重赋公开变量切换认证材料来源。
		frozen := *config
		config = &frozen
	}
	return Initializer{
		Name:     options.Name,
		Kind:     HostedInitializer,
		Requires: append([]string(nil), options.Requires...),
		Factory: func(context.Context, *Scope) (*InitializerInstance, error) {
			owner := &socketClientsOwner{
				plans:  plans,
				config: config,
			}
			return &InitializerInstance{Initialize: owner.prepare}, nil
		},
	}, nil
}

// freezeSocketClientPlans 业务作用：在拨号前验证全部身份和缓冲总额度，并冻结处理器映射。
// 参数说明：
// - options：调用方提供的可能继续变化的连接和回调集合。
// 返回：按名称排序的固定计划；任一项非法时拒绝整组。
func freezeSocketClientPlans(options SocketClientsOptions) ([]socketClientPlan, error) {
	if len(options.Clients) > maxSocketClients || len(options.EventHandlers) > len(options.Clients) {
		return nil, ErrSocketClientPlan
	}
	for name := range options.EventHandlers {
		if _, exists := options.Clients[name]; !exists {
			return nil, ErrSocketClientPlan
		}
	}
	plans := make([]socketClientPlan, 0, len(options.Clients))
	var buffers int64
	for name, input := range options.Clients {
		spec, err := normalizeSocketClientSpec(input)
		handlers := options.EventHandlers[name]
		if err != nil || !validSocketClientName(name) || len(handlers) > maxSocketClientEvents {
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
		plan := socketClientPlan{
			name:     name,
			spec:     spec,
			secretID: secretID,
			handlers: make(map[string]naws.ClientEventCallback, len(handlers)),
		}
		for event, handler := range handlers {
			if !validSocketClientName(event) || handler == nil {
				return nil, ErrSocketClientPlan
			}
			plan.handlers[event] = handler
		}
		plans = append(plans, plan)
	}
	sort.Slice(plans, func(i, j int) bool {
		return plans[i].name < plans[j].name
	})
	return plans, nil
}

// normalizeSocketClientSpec 业务作用：确定原生出站协议字段、时钟与每会话容量的使用边界。
// 参数说明：
// - spec：单个客户连接的声明，以及需要填充的零值默认项。
// 返回：可构建的计划或固定的非法输入错误，不访问对端。
func normalizeSocketClientSpec(spec SocketClientSpec) (SocketClientSpec, error) {
	if spec.Address == "" || len(spec.Address) > 512 || strings.Contains(spec.Address, "@") || strings.Contains(spec.Address, "://") {
		return SocketClientSpec{}, ErrSocketClientPlan
	}
	for _, value := range []string{spec.Address, spec.Endpoint, spec.DeviceID, spec.Version} {
		if len(value) > 512 || !utf8.ValidString(value) {
			return SocketClientSpec{}, ErrSocketClientPlan
		}
	}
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
	if spec.ConnectTimeout < time.Millisecond || spec.ConnectTimeout > 5*time.Minute ||
		spec.ReconnectMin < time.Millisecond || spec.ReconnectMin > spec.ReconnectMax || spec.ReconnectMax > time.Minute ||
		spec.QueueCapacity < 1 || spec.QueueCapacity > 4096 || spec.MaxFrameBytes < 1 || spec.MaxFrameBytes > 16<<20 {
		return SocketClientSpec{}, ErrSocketClientPlan
	}
	return spec, nil
}

// validSocketClientName 业务作用：为资源和事件保留相同的有界 UTF-8 身份，避免生成不安全的控制字符名称。
// 参数说明：
// - name：原连接名或事件名。
// 返回：按资源目录语法合法且不超过 128 字节时为 true。
func validSocketClientName(name string) bool {
	return len(name) <= 128 && validResourceName(name)
}
