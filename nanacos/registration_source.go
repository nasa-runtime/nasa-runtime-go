package nanacos

import (
	"strings"
	"time"

	"nasa/nabase/httpclient"
)

// RegistrationSource 描述启动配置冻结的单一 Nacos 命名权威及实际写入范围。
type RegistrationSource struct {
	Endpoint  string
	Namespace string
	Group     string
	Cluster   string
	Service   string
	Timeout   time.Duration
}

// MatchesRegistrationSource 业务作用：拒绝将同一文件注册交给端点、作用域或时限不同的命名客户端。
// 参数说明：
// - source：由宿主已冻结的注册来源，服务是文件别名解析后的实际 Nacos 名称。
// 返回：当前客户端与原单一命名权威的固定字段完全一致时为 true。
func (c *Client) MatchesRegistrationSource(source RegistrationSource) bool {
	if c == nil || c.http == nil || source.Validate() != nil {
		return false
	}
	endpoint, _ := nacosBaseEndpoint(source.Endpoint)
	return c.baseURL == endpoint.String() && c.namespace == scopeDefault(source.Namespace, "public") &&
		c.group == scopeDefault(source.Group, "DEFAULT_GROUP") && c.cluster == scopeDefault(source.Cluster, "DEFAULT") &&
		c.timeout == source.Timeout
}

// Validate 业务作用：在装配远端实例前拒绝歧义来源、写入范围和不受支持的命名协议输入。
// 参数说明: 无。
// 返回：配置可以准确表达为当前单一命名客户端的注册来源时成功。
func (s RegistrationSource) Validate() error {
	_, endpointValid := nacosBaseEndpoint(s.Endpoint)
	if !endpointValid || strings.Contains(s.Endpoint, ",") || !validName(scopeDefault(s.Namespace, "public"), 128) ||
		!validName(scopeDefault(s.Group, "DEFAULT_GROUP"), 128) || !validName(scopeDefault(s.Cluster, "DEFAULT"), 128) ||
		!validName(s.Service, 512) || s.Timeout <= 0 || s.Timeout > httpclient.MaxTimeout {
		return ErrConfig
	}
	return nil
}
