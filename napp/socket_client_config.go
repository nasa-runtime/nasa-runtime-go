package napp

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"nasa/naws"
)

const socketClientsConfigPath = "ws_clients"

// SocketClientsPlan 持有从同一个配置快照校验、排序的启用连接与材料读取资格。
type SocketClientsPlan struct {
	snapshot *ConfigSnapshot
	clients  []socketClientPlan
}

// SocketClientsRegistration 声明 Service 初始化器的身份、直接依赖和命名事件处理器。
type SocketClientsRegistration struct {
	Name          string
	Requires      []string
	EventHandlers map[string]map[string]naws.ClientEventCallback
}

// SocketClientsPlan 业务作用：从固定配置快照读取完整的 ws_clients，并确定同代启用的出站连接。
// 参数说明：
// - ctx：配置节点复制与整批验证的取消或期限。
// 返回：不可变的启用计划；根缺失表示空计划，非法声明拒绝整组，解析无网络或材料读取副作用。
func (s *ConfigSnapshot) SocketClientsPlan(ctx context.Context) (*SocketClientsPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		return nil, ErrConfigSnapshotInvalid
	}
	if ctx == nil {
		return nil, ErrSocketClientPlan
	}
	// 从读取第一项前固定原快照，使定义和随后认证时使用的材料不能分属两代。
	snapshot := *s
	value, exists, err := snapshot.Lookup(ctx, socketClientsConfigPath)
	if err != nil {
		return nil, err
	}
	var plans []socketClientPlan
	if exists {
		plans, err = parseSocketClientsConfig(ctx, value)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &SocketClientsPlan{
		snapshot: &snapshot,
		clients:  plans,
	}, nil
}

// Names 业务作用：提供已启用连接的稳定资源身份，供宿主登记直接消费者。
// 参数说明: 无。
// 返回：按名称排序的独立副本，不包含禁用条目、地址或凭据。
func (p *SocketClientsPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.clients))
	for i, plan := range p.clients {
		names[i] = plan.name
	}
	return names
}

// SecretIDs 业务作用：为启动材料授权提供启用出站连接实际引用的身份集合。
// 参数说明: 无。
// 返回：去重且排序的独立身份副本，不包含禁用计划的引用或材料正文。
func (p *SocketClientsPlan) SecretIDs() []string {
	if p == nil {
		return nil
	}
	ids := make([]string, 0, len(p.clients))
	for _, client := range p.clients {
		if client.secretID != "" {
			ids = append(ids, client.secretID)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// String 业务作用：避免普通格式化展开出站配置或材料身份。
// 参数说明: 无。
// 返回：固定安全摘要。
func (p SocketClientsPlan) String() string {
	return "napp.SocketClientsPlan"
}

// GoString 业务作用：避免详细格式化递归展开私有计划。
// 参数说明: 无。
// 返回：固定安全摘要。
func (p SocketClientsPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：使结构化日志保留计划类型而不读取原对端配置或材料。
// 参数说明: 无。
// 返回：固定安全字符串。
func (p SocketClientsPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// Initializer 业务作用：让 Service 确切使用原配置计划与同代材料，并为该应用冻结事件处理器。
// 参数说明：
// - registration：可选初始化器名称、直接依赖与已启用客户端的事件登记。
// 返回：尚未启动的 Hosted 初始化器；对未知或禁用名称登记处理器时拒绝。
func (p *SocketClientsPlan) Initializer(registration SocketClientsRegistration) (Initializer, error) {
	if p == nil || p.snapshot == nil {
		return Initializer{}, ErrSocketClientPlan
	}
	return socketClientsInitializer(registration.Name, registration.Requires, p.snapshot, p.clients, registration.EventHandlers)
}

// parseSocketClientsConfig 业务作用：限制命名目录与语法，只有显式启用的条目才取得实际连接资格。
// 参数说明：
// - ctx：每条声明的共同取消范围。
// - value：原快照中存在的 ws_clients 节点。
// 返回：已启用、完整验证的计划；显式 null、非映射、未知字段或超额时拒绝。
func parseSocketClientsConfig(ctx context.Context, value any) ([]socketClientPlan, error) {
	definitions, ok := value.(map[string]any)
	if !ok || len(definitions) > maxSocketClients {
		return nil, ErrSocketClientPlan
	}
	clients := make(map[string]SocketClientSpec, len(definitions))
	for name, definition := range definitions {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseSocketClientConfig(definition)
		if err != nil {
			return nil, err
		}
		if enabled {
			clients[name] = spec
		}
	}
	return freezeSocketClientPlans(clients, false)
}

// parseSocketClientConfig 业务作用：严格解释单个配置节点，保留缺失、显式空值和零值的协议区别。
// 参数说明：
// - value：单个命名计划的原始结构。
// 返回：已填充缺省值的声明与启用状态；禁用项仍检查字段结构，但没有实际凭据读取或容量预留。
func parseSocketClientConfig(value any) (SocketClientSpec, bool, error) {
	fields, ok := value.(map[string]any)
	if !ok {
		return SocketClientSpec{}, false, ErrSocketClientPlan
	}
	enabled := false
	if raw, present := fields["enabled"]; present {
		if enabled, ok = raw.(bool); !ok {
			return SocketClientSpec{}, false, ErrSocketClientPlan
		}
	}
	spec := defaultSocketClientSpec(SocketClientSpec{})
	protocol := map[string]*string{
		"address":   &spec.Address,
		"endpoint":  &spec.Endpoint,
		"token":     &spec.TokenSecret,
		"device_id": &spec.DeviceID,
		"version":   &spec.Version,
	}
	durations := map[string]*time.Duration{
		"connect_timeout_ms": &spec.ConnectTimeout,
		"reconnect_min_ms":   &spec.ReconnectMin,
		"reconnect_max_ms":   &spec.ReconnectMax,
	}
	capacities := map[string]*int{
		"queue_capacity":  &spec.QueueCapacity,
		"max_frame_bytes": &spec.MaxFrameBytes,
	}
	flags := map[string]*bool{
		"auto_reconnect": &spec.AutoReconnect,
		"critical":       &spec.Critical,
	}
	for key, raw := range fields {
		if key == "enabled" {
			continue
		}
		if target, present := flags[key]; present {
			flag, ok := raw.(bool)
			if !ok {
				return SocketClientSpec{}, false, ErrSocketClientPlan
			}
			*target = flag
			continue
		}
		if target, present := protocol[key]; present {
			if raw == nil {
				continue
			}
			text, ok := raw.(string)
			if !ok || key == "token" && enabled && text == "" {
				return SocketClientSpec{}, false, ErrSocketClientPlan
			}
			*target = text
			continue
		}
		period := durations[key]
		capacity := capacities[key]
		if period == nil && capacity == nil {
			return SocketClientSpec{}, false, ErrSocketClientPlan
		}
		if raw == nil {
			continue
		}
		number, ok := socketConfigUnsigned(raw)
		if !ok {
			return SocketClientSpec{}, false, ErrSocketClientPlan
		}
		if !enabled {
			continue
		}
		if period != nil {
			// 先限制原毫秒数再换算，不能让极大无符号值溢出成合法短期限。
			if number > 300000 {
				return SocketClientSpec{}, false, ErrSocketClientPlan
			}
			*period = time.Duration(number) * time.Millisecond
		} else {
			if number > 16<<20 {
				return SocketClientSpec{}, false, ErrSocketClientPlan
			}
			*capacity = int(number)
		}
	}
	return spec, enabled, nil
}

// socketConfigUnsigned 业务作用：容量和时钟只接受配置中的非负整数，避免字符串或浮点转换改变原声明。
// 参数说明：
// - value：原配置节点中的数字值。
// 返回：可无损表示的原非负整数；其它类型或负数拒绝。
func socketConfigUnsigned(value any) (uint64, bool) {
	switch number := value.(type) {
	case uint64:
		return number, true
	case int64:
		if number >= 0 {
			return uint64(number), true
		}
	}
	return 0, false
}
