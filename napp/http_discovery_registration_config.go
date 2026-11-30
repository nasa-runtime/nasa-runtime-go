package napp

import (
	"net/netip"
	"time"

	consul "nasa/nadisc-consul"
)

// ConsulHTTPRegistrationFilePlan 固定同代文件中的可写连接、实际注册及其就绪策略。
type ConsulHTTPRegistrationFilePlan struct {
	qualifier string
	source    consul.RegistrationSource
	options   ConsulHTTPRegistrationOptions
	readiness DiscoveryRegistrationReadiness
}

// ConsulHTTPRegistration 取得原文件明确引用的 HTTP 监听注册目标。
//
// 业务作用：共用资格探针的原启动快照，冻结代理入口、广告端点、服务别名和远端时限。
// 参数说明:
//   - name：同一 discovery.registrations 中的精确本地标识。
//
// 返回：可绑定原 agent 和一致目录的 HTTP 或 TTL 检查计划；未启用、缺席或声明无效时拒绝。
func (plan *DiscoveryEligibilityPlan) ConsulHTTPRegistration(name string) (*ConsulHTTPRegistrationFilePlan, error) {
	if plan == nil || plan.options == nil || !validDiscoveryEligibilityName(name) {
		return nil, ErrConsulHTTPRegistration
	}
	fields, _ := plan.declaration.(map[string]any)
	registrations, _ := fields["registrations"].(map[string]any)
	registration, exists := registrations[name].(map[string]any)
	qualifier, valid := discoveryRegistrationQualifier(registration)
	if !exists || !valid {
		return nil, ErrConsulHTTPRegistration
	}
	connections, _ := fields["connections"].(map[string]any)
	connection, _ := connections[qualifier].(map[string]any)
	if connection["provider"] != "consul" {
		return nil, ErrConsulHTTPRegistration
	}
	backend, _ := connection["consul"].(map[string]any)
	services, _ := backend["services"].(map[string]any)
	alias, _ := registration["service_name"].(string)
	service, _ := services[alias].(string)
	agent, _ := backend["agent_addr"].(string)
	api, _ := backend["api_addr"].(string)
	datacenter, _ := backend["datacenter"].(string)
	file := &ConsulHTTPRegistrationFilePlan{
		qualifier: qualifier,
		source: consul.RegistrationSource{
			AgentEndpoint: agent,
			APIEndpoint:   api,
			Datacenter:    datacenter,
			Alias:         alias,
			Service:       service,
		},
		options: ConsulHTTPRegistrationOptions{
			ListenerOwner: "web",
			Registration:  name,
			Service:       alias,
		},
		readiness: DiscoveryRegistrationReadiness{StartupRequired: true},
	}
	if err := file.source.Validate(); err != nil {
		// 原文件需要独立写入和一致读权威；只声明 API 的发现连接不能取得写入资格。
		return nil, ErrConsulHTTPRegistration
	}
	if !file.readTarget(registration) || !file.readTiming(registration, connection) {
		return nil, ErrConsulHTTPRegistration
	}
	if file.options.TTL == 0 && !plan.probe {
		// 由 agent 主动请求的检查必须由实际应用开放原资格 HTTP 入口；TTL 续报使用独立本地证据。
		return nil, ErrConsulHTTPRegistration
	}
	return file, nil
}

// Registration 交付绑定同一资格目录所需的固定注册策略和连接身份。
//
// 业务作用：宿主使用原本地标识和 qualifier 选择后端，保持启动与运行证据策略各自独立。
// 参数说明: 无。
// 返回：原注册标识、连接名及可复制的就绪策略；空计划返回零值。
func (file *ConsulHTTPRegistrationFilePlan) Registration() (string, string, DiscoveryRegistrationReadiness) {
	if file == nil {
		return "", "", DiscoveryRegistrationReadiness{}
	}
	return file.options.Registration, file.qualifier, file.readiness
}

// Component 把文件计划绑定到宿主拥有的原 Consul 读写能力。
//
// 业务作用：文件与宿主提供的 agent、目录及服务映射必须同代一致，绑定阶段不提交注册。
// 参数说明:
//   - agent：由宿主使用原凭据验证的写入 agent。
//   - catalog：由宿主持有的原一致查询目录。
//   - eligibilityOwner：由同一文件计划注册本地目标的组件名，缺省为 discovery。
//
// 返回：可加入原应用的受管 HTTP 注册组件，源域与声明不同则拒绝。
func (file *ConsulHTTPRegistrationFilePlan) Component(agent *consul.Agent, catalog *consul.Provider, eligibilityOwner string) (Component, error) {
	if file == nil || !agent.MatchesRegistrationSource(catalog, file.source) {
		return Component{}, ErrConsulHTTPRegistration
	}
	if eligibilityOwner == "" {
		eligibilityOwner = "discovery"
	}
	options := file.options
	options.DiscoveryEligibilityOwner = eligibilityOwner
	readiness := file.readiness
	options.expectedReadiness = &readiness
	return NewConsulHTTPRegistrationComponent(agent, catalog, options)
}

// readTarget 在写入前冻结文件声明的监听、地址、元数据和就绪条件。
//
// 业务作用：资格引用需来自同一实际 HTTP 监听，广告覆盖不改变探针真实负责的路径。
// 参数说明:
//   - registration：已确认属于原 Consul 连接的目标映射。
//
// 返回：单目标字段合法且所属资格可由当前组件交付时为 true。
func (file *ConsulHTTPRegistrationFilePlan) readTarget(registration map[string]any) bool {
	var eligibility string
	for key, value := range registration {
		var valid bool
		switch key {
		case "service_name", "qualifier", "connection_ref", "consul", "monitor_interval_ms", "observation_grace_ms", "deregister_timeout_ms":
			continue
		case "nacos":
			valid = value == nil
		case "startup_required":
			file.readiness.StartupRequired, valid = value.(bool)
		case "readiness_critical":
			file.readiness.ReadinessCritical, valid = value.(bool)
		case "listener_ref", "eligibility_ref", "ip", "port":
			if value == nil {
				continue
			}
			switch key {
			case "listener_ref":
				file.options.ListenerOwner, valid = value.(string)
				valid = valid && validDiscoveryEligibilityName(file.options.ListenerOwner)
			case "eligibility_ref":
				eligibility, valid = value.(string)
				valid = valid && validDiscoveryEligibilityName(eligibility)
			case "ip":
				if text, ok := value.(string); ok {
					ip, err := netip.ParseAddr(text)
					ip = ip.Unmap()
					file.options.AdvertiseIP = ip
					valid = err == nil && !ip.IsUnspecified() && !ip.IsMulticast() && ip.Zone() == ""
				}
			case "port":
				port, numeric := configUnsigned(value)
				valid = numeric && port > 0 && port <= 65535
				file.options.AdvertisePort = uint16(port)
			}
		case "metadata":
			var metadata map[string]any
			metadata, valid = value.(map[string]any)
			if !valid || len(metadata) > 128 {
				return false
			}
			file.options.Metadata = make(map[string]string, len(metadata))
			for name, raw := range metadata {
				text, ok := raw.(string)
				if !ok || len(name) > 256 || len(text) > 4096 {
					return false
				}
				file.options.Metadata[name] = text
			}
		}
		if !valid {
			return false
		}
	}
	return eligibility == "" || eligibility == file.options.ListenerOwner
}

// readTiming 绑定原 Consul 检查及同一连接的服务回查时限。
//
// 业务作用：冻结远端 HTTP 检查或主动 TTL 续报，观察宽限必须覆盖一个完整监控周期。
// 参数说明:
//   - registration：当前原注册声明及其后端检查对象。
//   - connection：包含原请求时限的同一 Consul 连接声明。
//
// 返回：原 Consul 检查及全部实际时限可安装时为 true。
func (file *ConsulHTTPRegistrationFilePlan) readTiming(registration, connection map[string]any) bool {
	backend, _ := registration["consul"].(map[string]any)
	check, _ := backend["check"].(map[string]any)
	if len(backend) != 1 {
		return false
	}
	type timingField struct {
		node     map[string]any
		name     string
		fallback time.Duration
		target   *time.Duration
	}
	fields := []timingField{
		{
			node:     registration,
			name:     "monitor_interval_ms",
			fallback: 5 * time.Second,
			target:   &file.options.MonitorInterval,
		},
		{
			node:     registration,
			name:     "observation_grace_ms",
			fallback: 15 * time.Second,
			target:   &file.options.ObservationGrace,
		},
		{
			node:     registration,
			name:     "deregister_timeout_ms",
			fallback: 3 * time.Second,
			target:   &file.options.DeregisterTimeout,
		},
		{
			node:     connection,
			name:     "request_timeout_ms",
			fallback: 3 * time.Second,
			target:   &file.options.MonitorTimeout,
		},
	}
	switch check["mode"] {
	case "http":
		probe, _ := check["url"].(string)
		if _, valid := parseConsulHTTPProbeURL(probe); !valid || len(check) != 4 {
			return false
		}
		file.options.ProbeURL = probe
		fields = append(fields,
			timingField{
				node:   check,
				name:   "interval_ms",
				target: &file.options.ProbeInterval,
			},
			timingField{
				node:   check,
				name:   "timeout_ms",
				target: &file.options.ProbeTimeout,
			},
		)
	case "ttl":
		if len(check) != 3 {
			return false
		}
		fields = append(fields,
			timingField{
				node:   check,
				name:   "ttl_ms",
				target: &file.options.TTL,
			},
			timingField{
				node:   check,
				name:   "report_interval_ms",
				target: &file.options.ReportInterval,
			},
		)
	default:
		return false
	}
	for _, field := range fields {
		value, exists := field.node[field.name]
		if !exists && field.fallback != 0 {
			*field.target = field.fallback
			continue
		}
		millis, numeric := configUnsigned(value)
		if !numeric || millis == 0 || millis > uint64(24*time.Hour/time.Millisecond) {
			return false
		}
		*field.target = time.Duration(millis) * time.Millisecond
	}
	return freezeConsulHTTPRegistrationTiming(&file.options)
}
