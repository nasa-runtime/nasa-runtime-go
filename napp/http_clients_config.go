package napp

import (
	"context"
	"errors"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/idna"

	"nasa/nabase/httpclient"
	securehttp "nasa/nasecret-http"
)

const (
	httpClientsConfigPath = "http_clients"
	maxHTTPSClientNames   = 64
	maxHTTPSRequestMillis = 300_000
	defaultHTTPSBodyBytes = 16 << 20
)

// ErrHTTPClientPlan 表示命名 HTTPS 的声明、目标或材料不可用于本代。
var ErrHTTPClientPlan = errors.New("napp: invalid named HTTPS configuration or material")

type namedHTTPSPlan struct {
	base   url.URL
	origin httpsOrigin
	tls    securehttp.TLSHTTPClientConfig
}

type httpsOrigin struct {
	host string
	port uint16
}

// HTTPClientSecretIDs 业务作用：给宿主提供启用 HTTPS 客户端所引用的稳定材料身份，以便授予明确来源权限。
// 参数说明：
// - ctx：配置复制与各条声明验证的共同期限。
// 返回：按身份排序去重的新副本。无启用项时为空，非法声明不交付部分身份，不读取材料。
func (s *ConfigSnapshot) HTTPClientSecretIDs(ctx context.Context) ([]string, error) {
	plans, err := s.namedHTTPSPlans(ctx)
	if err != nil {
		return nil, err
	}
	ids := make(map[string]struct{})
	for _, plan := range plans {
		if plan.tls.Identity != nil {
			ids[plan.tls.Identity.CertificateChain] = struct{}{}
			ids[plan.tls.Identity.PrivateKey] = struct{}{}
		}
		if plan.tls.Trust != "" {
			ids[plan.tls.Trust] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(ids)), nil
}

// namedHTTPSPlans 业务作用：整批验证同一快照的命名 HTTPS 配置，确定可登记的初始名称和目标。
// 参数说明：
// - ctx：同一快照的复制和验证期限。
// 返回：按名称排序的启用计划。缺失段为空，任何未知字段、非法值或超量名称拒绝整批候选。
func (s *ConfigSnapshot) namedHTTPSPlans(ctx context.Context) ([]namedHTTPSPlan, error) {
	if ctx == nil {
		return nil, ErrHTTPClientPlan
	}
	value, exists, err := s.Lookup(ctx, httpClientsConfigPath)
	if err != nil || !exists {
		return nil, err
	}
	fields, ok := value.(map[string]any)
	if !ok || len(fields) > maxHTTPSClientNames {
		return nil, ErrHTTPClientPlan
	}
	plans := make([]namedHTTPSPlan, 0, len(fields))
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		plan, enabled, err := parseNamedHTTPSPlan(name, fields[name])
		if err != nil {
			return nil, err
		}
		if enabled {
			plans = append(plans, plan)
		}
	}
	return plans, ctx.Err()
}

// parseNamedHTTPSPlan 业务作用：约束一个命名 HTTPS 客户端的目标、同代秘密引用和调用额度。
// 参数说明：
// - name：同一应用内原样匹配的客户端身份。
// - value：该客户端原配置节点。
// 返回：启用时交付规范目标与有效预算；禁用项仍检查声明结构，非法项拒绝整代准备。
func parseNamedHTTPSPlan(name string, value any) (namedHTTPSPlan, bool, error) {
	var plan namedHTTPSPlan
	fields, ok := value.(map[string]any)
	if !ok {
		return plan, false, ErrHTTPClientPlan
	}
	var enabled bool
	var base, certificate, privateKey, trust *string
	timeout, maxBody := uint64(10_000), uint64(defaultHTTPSBodyBytes)
	for key, raw := range fields {
		switch key {
		case "enabled":
			enabled, ok = raw.(bool)
		case "base_url":
			base, ok = optionalConfigString(raw)
		case "certificate":
			certificate, ok = optionalConfigString(raw)
		case "private_key":
			privateKey, ok = optionalConfigString(raw)
		case "trust":
			trust, ok = optionalConfigString(raw)
		case "request_timeout_ms":
			if raw != nil {
				timeout, ok = configUnsigned(raw)
			}
		case "max_body_bytes":
			if raw != nil {
				maxBody, ok = configUnsigned(raw)
			}
		default:
			ok = false
		}
		if !ok {
			return plan, false, ErrHTTPClientPlan
		}
	}
	if !enabled {
		return plan, false, nil
	}
	if !validNamedHTTPSID(name) || base == nil || len(*base) > httpclient.MaxURLBytes || strings.Contains(*base, "#") ||
		timeout == 0 || timeout > maxHTTPSRequestMillis || maxBody == 0 || maxBody > httpclient.MaxHTTPSBodyBytes ||
		(certificate == nil) != (privateKey == nil) {
		return plan, false, ErrHTTPClientPlan
	}
	parsed, err := url.Parse(*base)
	if err != nil || parsed.ForceQuery || parsed.RawQuery != "" {
		return plan, false, ErrHTTPClientPlan
	}
	origin, ok := namedHTTPSOrigin(parsed)
	if !ok {
		return plan, false, ErrHTTPClientPlan
	}
	parsed.Host = origin.host
	if origin.port != 443 {
		parsed.Host = net.JoinHostPort(origin.host, strconv.Itoa(int(origin.port)))
	} else if strings.Contains(origin.host, ":") {
		parsed.Host = "[" + origin.host + "]"
	}
	plan.base, plan.origin = *parsed, origin
	plan.tls = securehttp.TLSHTTPClientConfig{
		ParticipantID:  name,
		RequestTimeout: time.Duration(timeout) * time.Millisecond,
		MaxBodyBytes:   int(maxBody),
	}
	if certificate != nil {
		certID, certOK := namedHTTPSReference(*certificate)
		keyID, keyOK := namedHTTPSReference(*privateKey)
		if !certOK || !keyOK {
			return namedHTTPSPlan{}, false, ErrHTTPClientPlan
		}
		plan.tls.Identity = &securehttp.TLSIdentityRef{
			CertificateChain: certID,
			PrivateKey:       keyID,
		}
	}
	if trust != nil {
		plan.tls.Trust, ok = namedHTTPSReference(*trust)
		if !ok {
			return namedHTTPSPlan{}, false, ErrHTTPClientPlan
		}
	}
	return plan, true, nil
}

// optionalConfigString 业务作用：按可选配置合同读取地址或引用，区分空字符串和未声明的值。
// 参数说明：
// - value：YAML 求值后的原节点。
// 返回：节点为 null 时不提供值，文本按原样提供，其他类型拒绝。
func optionalConfigString(value any) (*string, bool) {
	if value == nil {
		return nil, true
	}
	text, ok := value.(string)
	return &text, ok
}

// validNamedHTTPSID 业务作用：为应用目录和同代 TLS 参与方使用同一个有限平面身份域。
// 参数说明：
// - name：客户端名称或材料 ID 原文。
// 返回：合法的 1 至 64 字节 ASCII 身份时为真，层级路径及特殊点段拒绝。
func validNamedHTTPSID(name string) bool {
	return len(name) > 0 && len(name) <= 64 && name != "." && name != ".." && secretASCIIName(name)
}

// namedHTTPSReference 业务作用：只从显式秘密定位符取得稳定身份，避免把配置值误用为 PEM 或来源权限。
// 参数说明：
// - locator：证书、私钥或信任包原声明。
// 返回：合法的同代材料 ID 及有效性，未读取原材料。
func namedHTTPSReference(locator string) (string, bool) {
	id, found := strings.CutPrefix(locator, "secret://")
	return id, found && validNamedHTTPSID(id)
}

// namedHTTPSOrigin 业务作用：将基址和已解析请求规范为同一 HTTPS 主机和有效端口，防止混淆地址编码。
// 参数说明：
// - target：已解析的基址或请求目标。
// 返回：规范 DNS 名或 IP 和显式端口，凭据、非 HTTPS、缺主机和非法端口拒绝。
func namedHTTPSOrigin(target *url.URL) (httpsOrigin, bool) {
	host := target.Hostname()
	if target.Scheme != "https" || target.Opaque != "" || target.User != nil || host == "" {
		return httpsOrigin{}, false
	}
	if address, err := netip.ParseAddr(host); err == nil {
		if address.Zone() != "" {
			return httpsOrigin{}, false
		}
		host = address.String()
	} else {
		host, err = idna.Lookup.ToASCII(host)
		if err != nil || host == "" || strings.Contains(host, ":") {
			return httpsOrigin{}, false
		}
	}
	port := uint64(443)
	if raw := target.Port(); raw != "" {
		var err error
		port, err = strconv.ParseUint(raw, 10, 16)
		if err != nil || port == 0 {
			return httpsOrigin{}, false
		}
	}
	return httpsOrigin{
		host: strings.ToLower(host),
		port: uint16(port),
	}, true
}
