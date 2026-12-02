package napp

import (
	"math"
	"strings"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nanacos"
)

// NacosHTTPRegistrationFilePlan 固定同代文件中的 Nacos 注册、客户端作用域及就绪策略。
type NacosHTTPRegistrationFilePlan struct {
	eligibility *DiscoveryEligibilityPlan
	qualifier   string
	source      nanacos.RegistrationSource
	options     NacosHTTPRegistrationOptions
	readiness   DiscoveryRegistrationReadiness
	login       *nanacos.NamingLogin
}

// NacosHTTPRegistration 业务作用：把同一启动文件中的后端别名、实际监听和注册属性冻结为可写计划。
// 参数说明：
// - name：原 discovery.registrations 内的精确目标名称。
// 返回：保持原服务及命名作用域的独立计划。禁用、歧义或不适用于当前监听的声明拒绝。
func (plan *DiscoveryEligibilityPlan) NacosHTTPRegistration(name string) (*NacosHTTPRegistrationFilePlan, error) {
	return plan.nacosRegistration(name, "web")
}

// nacosRegistration 业务作用：冻结同一配置代的命名权威、发布目标及监督策略，供对应的实际监听装配。
// 参数说明：
// - name：发现目录内的原注册名。
// - listener：原声明省略监听引用时的内置监听。
// 返回：可用的固定快照；资格、命名范围或维护期限不合法时拒绝。
func (plan *DiscoveryEligibilityPlan) nacosRegistration(name, listener string) (*NacosHTTPRegistrationFilePlan, error) {
	if plan == nil || plan.options == nil || !validDiscoveryEligibilityName(name) {
		return nil, ErrNacosHTTPRegistration
	}
	fields, _ := plan.declaration.(map[string]any)
	registrations, _ := fields["registrations"].(map[string]any)
	registration, exists := registrations[name].(map[string]any)
	qualifier, valid := discoveryRegistrationQualifier(registration)
	if !exists || !valid {
		return nil, ErrNacosHTTPRegistration
	}
	connections, _ := fields["connections"].(map[string]any)
	connection, _ := connections[qualifier].(map[string]any)
	if connection["provider"] != "nacos" {
		return nil, ErrNacosHTTPRegistration
	}
	target, valid := readDiscoveryFileTarget(registration, "nacos", listener)
	if !valid {
		return nil, ErrNacosHTTPRegistration
	}
	file := &NacosHTTPRegistrationFilePlan{
		eligibility: plan,
		qualifier:   qualifier,
		readiness:   target.readiness,
		options: NacosHTTPRegistrationOptions{
			ListenerOwner: target.listener,
			Registration:  name,
			AdvertiseIP:   target.ip,
			AdvertisePort: target.port,
			Metadata:      target.metadata,
		},
	}
	if !file.readInstance(registration["nacos"]) || !file.readConnection(registration, connection) || !file.readTiming(registration, connection) {
		return nil, ErrNacosHTTPRegistration
	}
	return file, nil
}

// Registration 业务作用：交付同一文件资格目录准备所需的本地注册目标及原连接引用。
// 参数说明: 无。
// 返回：原目标、连接 qualifier 和不可变就绪策略，空计划交付零值。
func (file *NacosHTTPRegistrationFilePlan) Registration() (string, string, DiscoveryRegistrationReadiness) {
	if file == nil {
		return "", "", DiscoveryRegistrationReadiness{}
	}
	return file.options.Registration, file.qualifier, file.readiness
}

// NewClient 业务作用：从同一启动代构造固定命名客户端，将登录材料、读取预算与原地址集合及权限范围绑定。
// 参数说明：
// - transport：宿主拥有的 HTTP 传输，文件声明私有 CA 时须使用相同的独占信任根。
// 返回：可交回 Component 的原配置客户端。只做本地装配，后续登录与读写共享原请求期限。
func (file *NacosHTTPRegistrationFilePlan) NewClient(transport *httpclient.Client) (*nanacos.Client, error) {
	if file == nil {
		return nil, ErrNacosHTTPRegistration
	}
	if roots := file.source.RootCAs; roots != nil && !transport.MatchesOwnedTLSRoots(roots) {
		// 文件显式指定 CA 时，默认系统根或来源不明的借用传输不能取得该命名客户端的信任权。
		return nil, ErrNacosHTTPRegistration
	}
	maxInstances, maxResponseBytes := file.source.MaxInstances, file.source.MaxResponseBytes
	if maxInstances == 0 {
		maxInstances = nanacos.DefaultManagedInstances
	}
	if maxResponseBytes == 0 {
		maxResponseBytes = nanacos.DefaultManagedResponseBytes
	}
	return nanacos.New(transport, nanacos.Options{
		Endpoints:        strings.Split(file.source.Endpoint, ","),
		Namespace:        file.source.Namespace,
		Group:            file.source.Group,
		Cluster:          file.source.Cluster,
		Timeout:          file.source.Timeout,
		Login:            file.login,
		MaxInstances:     maxInstances,
		MaxResponseBytes: maxResponseBytes,
	})
}

// Component 业务作用：只有与启动文件使用相同真实 Nacos 权威的客户端才能装配注册职责。
// 参数说明：
// - client：由宿主供应凭据及信任配置的实际命名客户端。
// - eligibilityOwner：同一应用准备原资格目录的组件，空值使用 discovery。
// 返回：可加入应用的监督组件；端点、命名作用域、期限或明确限额不同则拒绝，不访问后端。
func (file *NacosHTTPRegistrationFilePlan) Component(client *nanacos.Client, eligibilityOwner string) (Component, error) {
	if file == nil || !client.MatchesRegistrationSource(file.source) {
		// 客户端不能借同名服务跨 namespace、group、cluster 或不同服务器取得文件写入权。
		return Component{}, ErrNacosHTTPRegistration
	}
	if eligibilityOwner == "" {
		eligibilityOwner = "discovery"
	}
	options := file.options
	options.DiscoveryEligibilityOwner = eligibilityOwner
	options.expectedReadiness = &file.readiness
	component, err := NewNacosHTTPRegistrationComponent(client, options)
	if err != nil {
		return Component{}, err
	}
	component.discoveryBinding = &discoveryRegistrationBinding{
		plan: file.eligibility, name: options.Registration, listener: options.ListenerOwner, eligibility: eligibilityOwner,
	}
	return component, nil
}

// readInstance 业务作用：按原 Nacos 注册能力保存临时或持久属性、集群和实际权重。
// 参数说明：
// - raw：当前注册目标的 Nacos 专用配置，省略时使用临时实例默认值。
// 返回：严格识别各协议字段且完整验证时为 true。
func (file *NacosHTTPRegistrationFilePlan) readInstance(raw any) bool {
	file.source.Cluster = "DEFAULT"
	if raw == nil {
		return true
	}
	fields, valid := raw.(map[string]any)
	if !valid {
		return false
	}
	for key, value := range fields {
		switch key {
		case "cluster_name":
			cluster, valid := value.(string)
			if !valid || cluster == "" {
				return false
			}
			file.source.Cluster = cluster
		case "ephemeral":
			ephemeral, valid := value.(bool)
			if !valid {
				return false
			}
			file.options.Persistent = !ephemeral
		case "weight":
			weight, valid := value.(float64)
			if !valid {
				numeric, integer := configUnsigned(value)
				if !integer {
					return false
				}
				weight = float64(numeric)
			}
			if weight < 0 || math.IsNaN(weight) || math.IsInf(weight, 0) {
				return false
			}
			file.options.Weight = weight
			file.options.exactWeight = true
		default:
			return false
		}
	}
	return true
}

// readConnection 业务作用：解析同一 qualifier 的原服务、集群、读取限额与需要随启动代冻结的登录材料。
// 参数说明：
// - registration：含原服务别名的注册声明。
// - connection：同代目录中该注册选择的 Nacos 连接。
// 返回：实际目标服务和固定作用域均可表示时为 true。
func (file *NacosHTTPRegistrationFilePlan) readConnection(registration, connection map[string]any) bool {
	backend, _ := connection["nacos"].(map[string]any)
	services, _ := backend["services"].(map[string]any)
	alias, _ := registration["service_name"].(string)
	binding, _ := services[alias].(map[string]any)
	scope, valid := readNacosServiceBinding(binding)
	if !valid || scope.Cluster != "" && scope.Cluster != file.source.Cluster {
		// 文件实例的 cluster 与同一绑定的发现过滤不一致时，不能核对同一注册。
		return false
	}
	file.source.Service = scope.Name
	file.options.Service = scope.Name
	return file.readNacosBackend(backend)
}

// readNacosBackend 业务作用：冻结同一个 Nacos 后端的读取容量、连接身份、凭据和私有信任。
// 参数说明：
// - backend：具名连接中的原 nacos 对象。
// 返回：各声明能够建立唯一固定权威时为 true；不访问后端或委托其它连接。
func (file *NacosHTTPRegistrationFilePlan) readNacosBackend(backend map[string]any) bool {
	for key, dest := range map[string]*string{
		"server_addr": &file.source.Endpoint,
		"namespace":   &file.source.Namespace,
		"group":       &file.source.Group,
	} {
		if raw, exists := backend[key]; exists {
			value, valid := raw.(string)
			if !valid {
				return false
			}
			*dest = value
		}
	}
	if raw, exists := backend["group"]; exists && raw == "" {
		return false
	}
	if raw := backend["ca_pem"]; raw != nil {
		roots, valid := readNacosCA(raw)
		if !valid {
			return false
		}
		file.source.RootCAs = roots
	}
	if raw, exists := backend["max_instances"]; exists {
		number, valid := configUnsigned(raw)
		if !valid || number == 0 || number > nanacos.MaxNamingInstances {
			return false
		}
		file.source.MaxInstances = int(number)
	}
	if raw, exists := backend["max_response_bytes"]; exists {
		number, valid := configUnsigned(raw)
		if !valid || number == 0 || number > nanacos.MaxNamingResponseBytes {
			return false
		}
		file.source.MaxResponseBytes = int(number)
	}
	var username, password string
	for field, target := range map[string]*string{
		"username": &username,
		"password": &password,
	} {
		if raw, exists := backend[field]; exists {
			value, valid := raw.(string)
			if !valid {
				return false
			}
			*target = value
		}
	}
	if username != "" || password != "" {
		identity, err := nanacos.NewNamingLogin(username, password)
		if err != nil {
			// 缺少任一材料时拒绝候选，不能将明确的凭据配置降为匿名访问。
			return false
		}
		file.login = identity
	}
	return true
}

// readTiming 业务作用：把原连接期限和原注册观察策略实际交付同一监督，不因缺席字段延长请求。
// 参数说明：
// - registration：含原观察和摘流策略的单一注册目标。
// - connection：含后端请求预算的同一连接。
// 返回：各时间值及权威合同合法并可运行时为 true。
func (file *NacosHTTPRegistrationFilePlan) readTiming(registration, connection map[string]any) bool {
	var valid bool
	file.options.MonitorTimeout, valid = discoveryRegistrationDuration(connection, "request_timeout_ms", 3*time.Second)
	if !valid {
		return false
	}
	file.source.Timeout = file.options.MonitorTimeout
	file.options.MonitorInterval, valid = discoveryRegistrationDuration(registration, "monitor_interval_ms", 5*time.Second)
	if !valid {
		return false
	}
	file.options.ObservationGrace, valid = discoveryRegistrationDuration(registration, "observation_grace_ms", 15*time.Second)
	if !valid {
		return false
	}
	file.options.DeregisterTimeout, valid = discoveryRegistrationDuration(registration, "deregister_timeout_ms", 3*time.Second)
	return valid && file.source.Validate() == nil && freezeNacosHTTPRegistrationTiming(&file.options)
}
