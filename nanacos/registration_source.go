package nanacos

import (
	"crypto/x509"
	"strings"
	"time"

	"nasa/nabase/httpclient"
)

// RegistrationSource 描述启动配置冻结的同一 Nacos 命名权威及实际写入范围。
type RegistrationSource struct {
	Endpoint         string // 单一地址或同一集群的逗号分隔地址集合。
	Namespace        string
	Group            string
	Cluster          string
	Service          string
	Timeout          time.Duration
	MaxInstances     int
	MaxResponseBytes int
	RootCAs          *x509.CertPool // 需要匹配受管 TLS 传输实际执行的信任边界。
}

// MatchesRegistrationSource 业务作用：拒绝将同一文件注册交给端点、作用域、时限、预算或实际信任范围不同的客户端。
// 参数说明：
// - source：由宿主已冻结的注册来源，服务是文件别名解析后的实际 Nacos 名称。
// 返回：当前客户端与原地址集合及命名权威的固定字段完全一致时为 true。
func (c *Client) MatchesRegistrationSource(source RegistrationSource) bool {
	if c == nil || c.http == nil {
		return false
	}
	key, err := source.key()
	return err == nil && c.sourceKey == key && c.namespace == scopeDefault(source.Namespace, "public") &&
		c.group == scopeDefault(source.Group, "DEFAULT_GROUP") && c.cluster == scopeDefault(source.Cluster, "DEFAULT") &&
		c.timeout == source.Timeout &&
		(source.MaxInstances == 0 || c.discoveryLimit == source.MaxInstances && c.registrationLimit == source.MaxInstances) &&
		(source.MaxResponseBytes == 0 || c.responseLimit == source.MaxResponseBytes) &&
		(source.RootCAs == nil || c.http.MatchesOwnedTLSRoots(source.RootCAs))
}

// Validate 业务作用：在装配远端实例前拒绝歧义来源、写入范围和不受支持的命名协议输入。
// 参数说明: 无。
// 返回：配置可以准确表达为当前命名客户端的注册来源时成功。
func (s RegistrationSource) Validate() error {
	_, err := s.key()
	return err
}

// key 业务作用：由同一地址集合及合法命名作用域生成可与真实客户端核对的连接键。
// 参数说明: 无。
// 返回：规范入口集合身份，以及非法的地址、注册范围或读取预算。
func (s RegistrationSource) key() (string, error) {
	if !validName(scopeDefault(s.Namespace, "public"), 128) ||
		!validName(scopeDefault(s.Group, "DEFAULT_GROUP"), 128) || !validName(scopeDefault(s.Cluster, "DEFAULT"), 128) ||
		!validName(s.Service, 512) || s.Timeout <= 0 || s.Timeout > httpclient.MaxTimeout ||
		s.MaxInstances < 0 || s.MaxInstances > MaxNamingInstances ||
		s.MaxResponseBytes < 0 || s.MaxResponseBytes > MaxNamingResponseBytes {
		return "", ErrConfig
	}
	_, key, err := namingEndpoints("", strings.SplitN(s.Endpoint, ",", maxNamingEndpoints+1))
	return key, err
}
