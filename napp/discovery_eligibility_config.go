package napp

import (
	"context"
	"slices"
)

const (
	discoveryConfigPath                    = "discovery"
	defaultDiscoveryEligibilityConnections = 16
)

// DiscoveryEligibilityPlan 冻结启动配置中的探针开关和原注册目录。
type DiscoveryEligibilityPlan struct {
	parsed      bool
	exists      bool
	declaration any
	options     *DiscoveryEligibilityOptions
	probe       bool
}

// DiscoveryEligibilityPlan 从启动快照确定应用实际开放的发现资格探针。
//
// 业务作用：沿原发现开关和注册目标身份冻结本地资格，远端客户端由宿主的同代发现装配负责。
// 参数说明:
//   - ctx：读取及核对原发现声明的共同期限。
//
// 返回：可用于构造资格组件并保护同代请求的计划；无效段或注册引用拒绝。
func (s *ConfigSnapshot) DiscoveryEligibilityPlan(ctx context.Context) (*DiscoveryEligibilityPlan, error) {
	if ctx == nil {
		return nil, ErrDiscoveryEligibility
	}
	declaration, exists, err := s.Lookup(ctx, discoveryConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &DiscoveryEligibilityPlan{
		parsed:      true,
		exists:      exists,
		declaration: declaration,
	}
	if !exists {
		return plan, nil
	}
	fields, valid := declaration.(map[string]any)
	if !valid {
		return nil, ErrDiscoveryEligibility
	}
	options, err := parseDiscoveryEligibilityOptions(fields)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plan.options = options
	plan.probe, _ = fields["eligibility_probe"].(bool)
	return plan, nil
}

// Options 交付同一启动代的资格组件声明。
//
// 业务作用：按原发现与探针开关决定是否公开入口，调用方可在独立结果中命名组件。
// 参数说明: 无。
//
// 返回：启用时为独立选项，关闭或缺席时为 nil，未初始化计划拒绝。
func (plan *DiscoveryEligibilityPlan) Options() (*DiscoveryEligibilityOptions, error) {
	if plan == nil || !plan.parsed {
		return nil, ErrDiscoveryEligibility
	}
	if !plan.probe {
		return nil, nil
	}
	return plan.RegistrationEligibilityOptions()
}

// RegistrationEligibilityOptions 取得注册监督所需的同代本地资格组件选项。
//
// 业务作用：主动续租和本地注册可以使用真实应用资格，HTTP 探针只由其各自开关决定。
// 参数说明: 无。
// 返回：发现已启用时交付独立目录选项，发现关闭时为 nil，未初始化计划拒绝。
func (plan *DiscoveryEligibilityPlan) RegistrationEligibilityOptions() (*DiscoveryEligibilityOptions, error) {
	if plan == nil || !plan.parsed {
		return nil, ErrDiscoveryEligibility
	}
	if plan.options == nil {
		return nil, nil
	}
	options := *plan.options
	options.Registrations = slices.Clone(options.Registrations)
	return &options, nil
}

// parseDiscoveryEligibilityOptions 解析探针消费的原能见范围和注册别名。
//
// 业务作用：只有已声明连接和服务别名能取得本地目标身份，禁用时不保留待生效的注册或探针。
// 参数说明:
//   - fields：启动文件中已求值的整段 discovery 对象。
//
// 返回：启动资格组件的目标目录、未启用时的 nil 或固定配置错误。
func parseDiscoveryEligibilityOptions(fields map[string]any) (*DiscoveryEligibilityOptions, error) {
	var enabled, probe bool
	var valid bool
	var connections, registrations map[string]any
	var defaultConnection string
	connectionLimit := uint64(defaultDiscoveryEligibilityConnections)
	registrationLimit := uint64(defaultDiscoveryEligibilityRegistrations)
	for name, value := range fields {
		valid = false
		switch name {
		case "enabled":
			enabled, valid = value.(bool)
		case "eligibility_probe":
			probe, valid = value.(bool)
		case "connections":
			connections, valid = value.(map[string]any)
		case "registrations":
			registrations, valid = value.(map[string]any)
		case "default_connection":
			if value == nil {
				valid = true
			} else {
				defaultConnection, valid = value.(string)
				valid = valid && validDiscoveryEligibilityName(defaultConnection)
			}
		case "limits":
			var limits map[string]any
			limits, valid = value.(map[string]any)
			if valid {
				connectionLimit, registrationLimit, valid = discoveryEligibilityLimits(limits)
			}
		}
		if !valid {
			return nil, ErrDiscoveryEligibility
		}
	}
	if !enabled && (probe || len(connections) != 0 || len(registrations) != 0 || defaultConnection != "") {
		// 停用声明禁止保留可被后续误认为活动的本地资格身份与外部注册引用。
		return nil, ErrDiscoveryEligibility
	}
	if _, exists := connections[defaultConnection]; defaultConnection != "" && !exists {
		return nil, ErrDiscoveryEligibility
	}
	if uint64(len(connections)) > connectionLimit || uint64(len(registrations)) > registrationLimit {
		return nil, ErrDiscoveryEligibility
	}
	for name, value := range connections {
		if _, mapping := value.(map[string]any); !mapping || !validDiscoveryEligibilityName(name) {
			return nil, ErrDiscoveryEligibility
		}
	}
	targets := make([]string, 0, len(registrations))
	for name, value := range registrations {
		registration, mapping := value.(map[string]any)
		if !mapping || !validDiscoveryEligibilityName(name) || !discoveryRegistrationService(registration, connections) {
			// 不能用本地探针公开一个未经固定连接和服务合同确认的目标。
			return nil, ErrDiscoveryEligibility
		}
		targets = append(targets, name)
	}
	if !enabled {
		return nil, nil
	}
	slices.Sort(targets)
	return &DiscoveryEligibilityOptions{
		Registrations:    targets,
		MaxRegistrations: int(registrationLimit),
	}, nil
}

// discoveryEligibilityLimits 核对查找探针目标需要的原目录容量。
//
// 业务作用：探针只保存注册标识，连接和注册数量超限时避免发布不完整的资格目录。
// 参数说明:
//   - limits：原发现段共享的资源配置对象。
//
// 返回：连接和注册在本资格组件支持的实际限额及原数值是否合法。
func discoveryEligibilityLimits(limits map[string]any) (uint64, uint64, bool) {
	connections := uint64(defaultDiscoveryEligibilityConnections)
	registrations := uint64(defaultDiscoveryEligibilityRegistrations)
	if raw, exists := limits["max_connections"]; exists {
		value, valid := configUnsigned(raw)
		if !valid || value < 1 || value > 256 {
			return 0, 0, false
		}
		connections = value
	}
	if raw, exists := limits["max_registrations"]; exists {
		value, valid := configUnsigned(raw)
		if !valid || value < 1 || value > maxDiscoveryEligibilityRegistrations {
			return 0, 0, false
		}
		registrations = value
	}
	return connections, registrations, true
}

// discoveryRegistrationService 核对注册目标的可写连接和该连接内的服务别名。
//
// 业务作用：省略连接时仅选择 primary；同名服务不能通过另外的连接取得资格，发现读取连接不授予注册身份。
// 参数说明:
//   - registration：已选择的原注册目标声明。
//   - connections：同配置代的具名连接目录。
//
// 返回：连接、可写后端及精确服务匹配时为 true。
func discoveryRegistrationService(registration, connections map[string]any) bool {
	qualifier, valid := discoveryRegistrationQualifier(registration)
	if !valid {
		return false
	}
	service, valid := registration["service_name"].(string)
	if !valid || service == "" || len(service) > 512 {
		return false
	}
	connection, valid := connections[qualifier].(map[string]any)
	if !valid {
		return false
	}
	provider, _ := connection["provider"].(string)
	switch provider {
	case "nacos":
		if registration["consul"] != nil {
			return false
		}
	case "consul":
		if _, present := registration["consul"].(map[string]any); !present || registration["nacos"] != nil {
			return false
		}
	default:
		return false
	}
	backend, _ := connection[provider].(map[string]any)
	services, _ := backend["services"].(map[string]any)
	_, exists := services[service]
	return exists
}

// discoveryRegistrationQualifier 解析原注册使用的具名连接。
//
// 业务作用：主键缺席时只认固定 primary，兼容别名与主键同时出现会破坏写入权威的唯一性。
// 参数说明:
//   - registration：原配置中已解析的目标映射。
//
// 返回：唯一合法的连接名称及是否有效。
func discoveryRegistrationQualifier(registration map[string]any) (string, bool) {
	qualifier := "primary"
	_, current := registration["qualifier"]
	_, legacy := registration["connection_ref"]
	if current && legacy {
		return "", false
	}
	for _, key := range []string{"qualifier", "connection_ref"} {
		if raw, exists := registration[key]; exists {
			var valid bool
			qualifier, valid = raw.(string)
			if !valid || !validDiscoveryEligibilityName(qualifier) {
				return "", false
			}
		}
	}
	return qualifier, true
}
