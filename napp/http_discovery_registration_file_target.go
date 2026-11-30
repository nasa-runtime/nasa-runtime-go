package napp

import (
	"net/netip"
	"time"
)

type httpDiscoveryFileTarget struct {
	listener  string
	ip        netip.Addr
	port      uint16
	metadata  map[string]string
	readiness DiscoveryRegistrationReadiness
}

// readDiscoveryFileTarget 业务作用：从同一启动代冻结监听引用、广告端点、元数据和两类就绪条件。
// 参数说明：
// - fields：原注册目标声明。
// - provider：可为该目标写入实例的后端类型。
// - listener：声明省略时采用的内置监听引用。
// 返回：接受同一个实际监听可交付的精确资格与合法公共字段。
func readDiscoveryFileTarget(fields map[string]any, provider, listener string) (httpDiscoveryFileTarget, bool) {
	out := httpDiscoveryFileTarget{
		listener:  listener,
		readiness: DiscoveryRegistrationReadiness{StartupRequired: true},
	}
	var eligibility string
	for key, raw := range fields {
		var valid bool
		switch key {
		case "service_name", "qualifier", "connection_ref", "monitor_interval_ms", "observation_grace_ms", "deregister_timeout_ms":
			continue
		case "nacos", "consul":
			valid = key == provider || raw == nil
		case "startup_required":
			out.readiness.StartupRequired, valid = raw.(bool)
		case "readiness_critical":
			out.readiness.ReadinessCritical, valid = raw.(bool)
		case "listener_ref", "eligibility_ref":
			if raw == nil {
				continue
			}
			name, present := raw.(string)
			valid = present && validDiscoveryEligibilityName(name)
			if key == "listener_ref" {
				out.listener = name
			} else {
				eligibility = name
			}
		case "ip":
			if raw == nil {
				continue
			}
			if ip, present := raw.(string); present {
				address, err := netip.ParseAddr(ip)
				out.ip = address.Unmap()
				valid = err == nil && !out.ip.IsUnspecified() && !out.ip.IsMulticast() && out.ip.Zone() == ""
			}
		case "port":
			if raw == nil {
				continue
			}
			port, numeric := configUnsigned(raw)
			valid = numeric && port > 0 && port <= 65535
			out.port = uint16(port)
		case "metadata":
			values, present := raw.(map[string]any)
			if !present || len(values) > 128 {
				return httpDiscoveryFileTarget{}, false
			}
			out.metadata = make(map[string]string, len(values))
			for name, value := range values {
				text, ok := value.(string)
				if !ok || len(name) > 256 || len(text) > 4096 {
					return httpDiscoveryFileTarget{}, false
				}
				out.metadata[name] = text
			}
			valid = true
		}
		if !valid {
			return httpDiscoveryFileTarget{}, false
		}
	}
	// 当前目标的外部地址和本地资格必须都来自宿主已绑定的这个监听。
	return out, eligibility == "" || eligibility == out.listener
}

// discoveryRegistrationDuration 业务作用：只用精确的有界毫秒配置冻结真实注册和回查预算。
// 参数说明：
// - fields：包含当前毫秒配置键的声明。
// - name：相关期限的固定协议字段。
// - fallback：声明缺席时可使用的真实默认期限，零值要求显式声明。
// 返回：可用时长及是否为合法配置。显式零值和溢出拒绝。
func discoveryRegistrationDuration(fields map[string]any, name string, fallback time.Duration) (time.Duration, bool) {
	raw, exists := fields[name]
	if !exists && fallback != 0 {
		return fallback, true
	}
	number, valid := configUnsigned(raw)
	if !valid || number == 0 || number > uint64(24*time.Hour/time.Millisecond) {
		return 0, false
	}
	return time.Duration(number) * time.Millisecond, true
}
