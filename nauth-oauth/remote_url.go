package oauth

import (
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	MaxRemoteURLBytes = 4096
	MaxAllowedHosts   = 128
)

// ValidateRemoteHosts 业务作用：让配置装配在选择实际地址前完整校验精确host权限，不用临时URL或网络试探声明。
// 参数说明：
// - hosts：最多MaxAllowedHosts项的原host列表，重复项在去重前计费，调用期间不得并发改写。
// 返回：全部host符合原远程来源语法时nil；不解析DNS、不分配来源身份、不执行日志或取得连接权。
func ValidateRemoteHosts(hosts []string) error {
	if len(hosts) > MaxAllowedHosts {
		return ErrRemoteSourceInvalid
	}
	for _, host := range hosts {
		if _, err := remoteHost(host); err != nil {
			return err
		}
	}
	return nil
}

// remoteURL 业务作用：在任何HTTP连接前固定完整目的地址及精确host合同，拒绝URL凭据和重定向式信任扩张。
// 参数说明：
// - raw：配置交付的绝对来源URL，不从token或请求头读取。
// - allowed：可选精确host列表，最多MaxAllowedHosts项，去重前计费。
// 返回：独立规范host的受检URL；非法scheme、userinfo、fragment、host或端口均固定拒绝。
func remoteURL(raw string, allowed []string) (*url.URL, error) {
	if len(raw) == 0 || len(raw) > MaxRemoteURLBytes || !utf8.ValidString(raw) || strings.ContainsFunc(raw, unicode.IsControl) || strings.Contains(raw, "#") || len(allowed) > MaxAllowedHosts {
		return nil, ErrRemoteSourceInvalid
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.User != nil || parsed.Opaque != "" || parsed.Host == "" {
		return nil, ErrRemoteSourceInvalid
	}
	host, err := remoteHost(parsed.Hostname())
	if err != nil {
		return nil, err
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	// 明文只用于明确本机入口，实际拨号还须复验目标IP，不能仅依赖localhost的名称。
	if parsed.Scheme != "https" && !(parsed.Scheme == "http" && (host == "localhost" || host == "127.0.0.1" || host == "::1")) {
		return nil, ErrRemoteSourceInvalid
	}
	hosts := make(map[string]struct{}, len(allowed))
	for _, value := range allowed {
		canonical, err := remoteHost(value)
		if err != nil {
			return nil, err
		}
		hosts[canonical] = struct{}{}
	}
	if len(hosts) != 0 {
		if _, exists := hosts[host]; !exists {
			return nil, ErrRemoteSourceInvalid
		}
	}
	port := parsed.Port()
	if port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 || len(port) > 5 {
			return nil, ErrRemoteSourceInvalid
		}
		parsed.Host = net.JoinHostPort(host, port)
	} else {
		if strings.HasSuffix(parsed.Host, ":") {
			return nil, ErrRemoteSourceInvalid
		}
		parsed.Host = host
		if strings.Contains(host, ":") {
			parsed.Host = "[" + host + "]"
		}
	}
	return parsed, nil
}

// remoteHost 业务作用：为URL与allowlist统一精确的ASCII主机身份，不接受端口、通配、IDNA隐式转换或DNS别名扩张。
// 参数说明：
// - raw：不含方括号和端口的原host。
// 返回：规范小写域名或规范IP；空、带zone、超长、非法标签及尾点均拒绝，不解析DNS。
func remoteHost(raw string) (string, error) {
	if raw == "" || len(raw) > 253 {
		return "", ErrRemoteSourceInvalid
	}
	if address, err := netip.ParseAddr(raw); err == nil {
		if address.Zone() != "" {
			return "", ErrRemoteSourceInvalid
		}
		return address.String(), nil
	}
	host := strings.ToLower(raw)
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", ErrRemoteSourceInvalid
		}
		for _, char := range label {
			if !(char >= 'a' && char <= 'z' || char >= '0' && char <= '9' || char == '-') {
				return "", ErrRemoteSourceInvalid
			}
		}
	}
	return host, nil
}

// loopbackEndpoint 业务作用：在本机HTTP连接真正开始前复验已解析的数值IP，阻止localhost解析漂移泄漏明文请求。
// 参数说明：
// - endpoint：拨号器交付的实际数值IP与端口。
// 返回：只有无zone的实际loopback地址才成功，其它目标不建立连接，不执行日志IO。
func loopbackEndpoint(endpoint string) error {
	host, _, err := net.SplitHostPort(endpoint)
	if err != nil {
		return ErrRemoteSourceInvalid
	}
	address, err := netip.ParseAddr(host)
	if err != nil || address.Zone() != "" || !address.IsLoopback() {
		return ErrRemoteSourceInvalid
	}
	return nil
}
