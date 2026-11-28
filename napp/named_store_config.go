package napp

import "strings"

type namedStoreFields struct {
	enabled    bool
	driver     string
	source     string
	webDefault bool
}

// parseNamedStoreFields 业务作用：统一审计与幂等持久能力的名称、存储后端和可选入口声明。
// 参数说明：
// - node：同一个命名存储的原配置节点。
// 返回：已验证字段形状，省略或 null 的来源采用 default，未知字段或错误类型拒绝。
func parseNamedStoreFields(node any) (namedStoreFields, bool) {
	fields, ok := node.(map[string]any)
	if !ok {
		return namedStoreFields{}, false
	}
	result := namedStoreFields{source: "default"}
	for key, value := range fields {
		switch key {
		case "enabled":
			result.enabled, ok = value.(bool)
		case "driver":
			if value != nil {
				result.driver, ok = value.(string)
			}
		case "source":
			if value != nil {
				result.source, ok = value.(string)
			}
		case "web_default":
			result.webDefault, ok = value.(bool)
		default:
			ok = false
		}
		if !ok {
			return namedStoreFields{}, false
		}
	}
	return result, true
}

// validNamedStoreName 业务作用：保证配置名称和运行时资源查找原样匹配。
// 参数说明：
// - name：原始命名存储资源名称。
// 返回：最多 128 字节的合法非空名称时为真，首尾空白拒绝。
func validNamedStoreName(name string) bool {
	return len(name) <= 128 && validNamedStoreSource(name)
}

// validNamedStoreSource 业务作用：使配置只能绑定一个合法的原持久来源，避免空或归一化后匹配其它域。
// 参数说明：
// - source：业务配置中声明的原来源。
// 返回：原名满足应用资源语法且两端无空白时为真。
func validNamedStoreSource(source string) bool {
	return strings.TrimSpace(source) == source && validResourceName(source)
}
