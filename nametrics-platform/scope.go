package nametrics_platform

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"

	metrics "nasa/nametrics-core"
)

// ErrInvalid 表示平台模式、部署归属或资源声明超出平台合同。
var ErrInvalid = errors.New("nametrics-platform: invalid platform configuration")

// Scope 固定服务、部署环境和集群归属，实例变化不赋予平台资源的新权威。
type Scope struct {
	state *scopeState
}

type scopeState struct {
	service     string
	environment string
	cluster     string
}

// NewScope 业务作用：从原应用冻结身份投影平台资源归属，忽略进程内的实例标识。
// 参数说明：
// - identity：应用原部署身份，必须含服务、环境和集群。
// 返回：独立稳定的资源范围。空或无效身份拒绝，不读取端点或凭据。
func NewScope(identity *metrics.Identity) (*Scope, error) {
	labels, err := identity.Labels()
	if err != nil {
		return nil, ErrInvalid
	}
	var scope scopeState
	for _, label := range labels {
		switch label.Name {
		case "service_name":
			scope.service = label.Value
		case "deployment_environment":
			scope.environment = label.Value
		case "cluster":
			scope.cluster = label.Value
		}
	}
	if scope.service == "" || scope.environment == "" || scope.cluster == "" {
		return nil, ErrInvalid
	}
	return &Scope{state: &scope}, nil
}

// OwnerID 业务作用：为同一部署的不同平台资源计算确定 UID，确保滚动更新继续调和原资源。
// 参数说明：
// - kind：资源种类或固定规则名，只接纳有界标识。
// 返回：nasa- 前缀和截取的 SHA-256 十六进制摘要，空范围或非法种类拒绝。
func (s *Scope) OwnerID(kind string) (string, error) {
	if s == nil || s.state == nil || !validIdentifier(kind, 128) {
		return "", ErrInvalid
	}
	return s.state.ownerID(kind), nil
}

// ownerID 业务作用：按协议约定的字段顺序和零字节边界推导固定资源标识。
// 参数说明：
// - kind：受控的原资源名。
// 返回：同一组服务、环境、集群及类别始终得到相同的稳定标识。
func (s *scopeState) ownerID(kind string) string {
	value := strings.Join([]string{s.service, s.environment, s.cluster, kind}, "\x00")
	digest := sha256.Sum256([]byte(value))
	return "nasa-" + hex.EncodeToString(digest[:16])
}

// validIdentifier 业务作用：限制资源名可安全用于固定路径、查询范围和平台 UID。
// 参数说明：
// - value：候选的原始标识。
// - maximum：允许的最长字节数。
// 返回：只含 ASCII 字母、数字、点、连字符或下划线时成功。
func validIdentifier(value string, maximum int) bool {
	if len(value) == 0 || len(value) > maximum {
		return false
	}
	for _, char := range value {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || strings.ContainsRune("._-", char) {
			continue
		}
		return false
	}
	return true
}

// String 业务作用：默认诊断只交付固定范围类型。
// 参数说明: 无。
// 返回：不含部署字段的稳定文本。
func (s Scope) String() string {
	return "nametrics_platform.Scope"
}

// GoString 业务作用：详细诊断不展开部署环境或集群名称。
// 参数说明: 无。
// 返回：稳定范围类型文本。
func (s Scope) GoString() string {
	return s.String()
}

// LogValue 业务作用：以固定类型作为结构化诊断的安全范围字段。
// 参数说明: 无。
// 返回：不含真实部署名称的字符串值。
func (s Scope) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
