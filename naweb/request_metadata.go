package naweb

import (
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"unicode/utf8"

	"nasa/nalog"
)

const (
	MaxTrustedProxyPrefixes = 256
	MaxForwardedHops        = 32
	MaxForwardedHeaderBytes = 8192
	MaxUserAgentBytes       = 4096
)

var (
	ErrProxyPolicy     = errors.New("naweb: trusted proxy policy rejected")
	ErrRequestMetadata = errors.New("naweb: request metadata rejected")
)

var metadataEvents [3]nalog.EventGate

type ProxyPolicy struct {
	state *proxyPolicyState
}

type proxyPolicyState struct {
	trusted []netip.Prefix
	maxHops int
}

// NewProxyPolicy 业务作用：冻结来源IP提取的可信代理边界，防止任意调用者通过代理头自报可信来源。
// 参数说明：
// - trusted：最多256个可信代理网段；空集合表示始终采用连接来源，IPv4映射IPv6网段拒绝以免掩码语义混淆。
// - maxHops：最多允许的代理头地址数，范围1至32，不代表自动信任这些地址。
// 返回：不可变策略；非法、重复规范网段或超限整体拒绝，不解析DNS、不读取环境或创建连接。
func NewProxyPolicy(trusted []netip.Prefix, maxHops int) (*ProxyPolicy, error) {
	if len(trusted) > MaxTrustedProxyPrefixes || maxHops <= 0 || maxHops > MaxForwardedHops {
		observeMetadata(0, false)
		return nil, ErrProxyPolicy
	}
	prefixes := make([]netip.Prefix, 0, len(trusted))
	seen := make(map[netip.Prefix]struct{}, len(trusted))
	for _, prefix := range trusted {
		if !prefix.IsValid() || prefix.Addr().Is4In6() {
			observeMetadata(0, false)
			return nil, ErrProxyPolicy
		}
		prefix = prefix.Masked()
		if _, exists := seen[prefix]; exists {
			observeMetadata(0, false)
			return nil, ErrProxyPolicy
		}
		seen[prefix] = struct{}{}
		prefixes = append(prefixes, prefix)
	}
	policy := &ProxyPolicy{state: &proxyPolicyState{
		trusted: prefixes,
		maxHops: maxHops,
	}}
	observeMetadata(0, true)
	webLogger.Info("HTTP trusted proxy policy prepared", "trusted_prefixes", len(prefixes), "max_hops", maxHops)
	return policy, nil
}

// ClientIP 业务作用：仅从可信连接沿代理链向左剥离可信代理，取得第一个不可信地址，防止采用攻击者插入的最左地址。
// 参数说明：
// - request：宿主HTTP server交付的本次请求，RemoteAddr及Header在调用期间不得并发修改。
// 返回：无zone且IPv4映射已归一的地址；不可信直连忽略所有转发头。可信代理的头畸形、歧义或超预算时拒绝，不猜测或回退其它头。
func (p *ProxyPolicy) ClientIP(request *http.Request) (netip.Addr, error) {
	if p == nil || p.state == nil || request == nil {
		observeMetadata(1, false)
		return netip.Addr{}, ErrRequestMetadata
	}
	peer, err := remoteIP(request.RemoteAddr)
	if err != nil {
		observeMetadata(1, false)
		return netip.Addr{}, err
	}
	// 连接来源不在宿主授予的可信集合时，所有自报代理材料都没有改变身份的权威。
	if !p.state.trusts(peer) {
		observeMetadata(1, true)
		return peer, nil
	}
	values, exists, err := metadataHeader(request.Header, "X-Forwarded-For", p.state.maxHops, MaxForwardedHeaderBytes)
	if err != nil || exists && len(values) == 0 {
		observeMetadata(1, false)
		return netip.Addr{}, ErrRequestMetadata
	}
	if !exists {
		observeMetadata(1, true)
		return peer, nil
	}
	addresses := make([]netip.Addr, 0, p.state.maxHops)
	for _, value := range values {
		for {
			part, remainder, more := strings.Cut(value, ",")
			address, parseErr := netip.ParseAddr(strings.Trim(part, " \t"))
			if parseErr != nil || address.Zone() != "" || len(addresses) >= p.state.maxHops {
				observeMetadata(1, false)
				return netip.Addr{}, ErrRequestMetadata
			}
			addresses = append(addresses, address.Unmap())
			if !more {
				break
			}
			value = remainder
		}
	}
	current := peer
	for index := len(addresses) - 1; index >= 0 && p.state.trusts(current); index-- {
		current = addresses[index]
	}
	observeMetadata(1, true)
	return current, nil
}

// trusts 业务作用：以原冻结网段判断一个真实连接或已解析代理地址能否继续解释上游身份材料。
// 参数说明：
// - address：已归一且无zone的地址。
// 返回：命中明确可信网段时为真，不使用主机名、请求头或隐式私网规则扩大权限。
func (p *proxyPolicyState) trusts(address netip.Addr) bool {
	for _, prefix := range p.trusted {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}

// remoteIP 业务作用：从宿主连接地址取得物理IP，拒绝将域名、zone或畸形端口解释为可信代理身份。
// 参数说明：
// - remote：有限裸IP或IP:port，IPv6带端口时须使用括号。
// 返回：归一IP；非法或超过512字节拒绝，不发DNS查询。
func remoteIP(remote string) (netip.Addr, error) {
	if remote == "" || len(remote) > 512 {
		return netip.Addr{}, ErrRequestMetadata
	}
	address, err := netip.ParseAddr(remote)
	if err != nil {
		host, port, splitErr := net.SplitHostPort(remote)
		if splitErr != nil || port == "" || len(port) > 5 {
			return netip.Addr{}, ErrRequestMetadata
		}
		for index := 0; index < len(port); index++ {
			if port[index] < '0' || port[index] > '9' {
				return netip.Addr{}, ErrRequestMetadata
			}
		}
		number, portErr := strconv.ParseUint(port, 10, 16)
		if portErr != nil || number == 0 {
			return netip.Addr{}, ErrRequestMetadata
		}
		address, err = netip.ParseAddr(host)
	}
	if err != nil || address.Zone() != "" {
		return netip.Addr{}, ErrRequestMetadata
	}
	return address.Unmap(), nil
}

// RequestUserAgent 业务作用：提取有限且无歧义的浏览器声明供业务展示或统计，避免默认诊断暴露原始客户端材料。
// 参数说明：
// - request：由宿主交付的本次HTTP请求，调用期间不得并发修改Header。
// 返回：最多4096字节的独立UTF-8字符串，缺席或显式空值为空；别名、多个值或控制字符拒绝。该声明不证明设备或用户身份。
func RequestUserAgent(request *http.Request) (string, error) {
	if request == nil {
		observeMetadata(2, false)
		return "", ErrRequestMetadata
	}
	values, _, err := metadataHeader(request.Header, "User-Agent", 1, MaxUserAgentBytes)
	if err != nil {
		observeMetadata(2, false)
		return "", err
	}
	value := ""
	if len(values) == 1 {
		value = values[0]
	}
	if !utf8.ValidString(value) {
		observeMetadata(2, false)
		return "", ErrRequestMetadata
	}
	for index := 0; index < len(value); index++ {
		if value[index] < 32 && value[index] != '\t' || value[index] == 127 {
			observeMetadata(2, false)
			return "", ErrRequestMetadata
		}
	}
	observeMetadata(2, true)
	return strings.Clone(value), nil
}

// metadataHeader 业务作用：在解析指定来源材料前拒绝大小写别名及多值和字节超限，避免头map歧义扩大信任。
// 参数说明：
// - headers：最多256字段的请求头。
// - name：组件固定的规范头名。
// - maxValues：该材料允许的最大头行数。
// - maxBytes：这些头行的合计字节预算。
// 返回：只供本次同步读取的原值、是否存在及固定错误；不复制或保存任意请求头。
func metadataHeader(headers http.Header, name string, maxValues, maxBytes int) ([]string, bool, error) {
	if len(headers) > 256 {
		return nil, false, ErrRequestMetadata
	}
	var result []string
	exists := false
	for key, values := range headers {
		if !strings.EqualFold(key, name) {
			continue
		}
		if exists || len(values) > maxValues {
			return nil, false, ErrRequestMetadata
		}
		exists = true
		for _, value := range values {
			if len(value) > maxBytes {
				return nil, false, ErrRequestMetadata
			}
			maxBytes -= len(value)
		}
		result = values
	}
	return result, exists, nil
}

// observeMetadata 业务作用：使用配置、来源IP和浏览器声明三个有限来源观察拒绝与恢复，不记录原地址或代理头。
// 参数说明：
// - index：组件固定的三个材料来源之一。
// - accepted：完整材料是否通过本入口检查。
// 返回：有限WARN或恢复INFO及抑制数；不建立按IP或User-Agent扩张的状态表。
func observeMetadata(index int, accepted bool) {
	gate := &metadataEvents[index]
	if accepted {
		if decision := gate.Recovery(); decision.Emit {
			webLogger.Info("HTTP request metadata recovered", "source", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	} else if decision := gate.Failure(); decision.Emit {
		webLogger.Warn("HTTP request metadata refused", "source", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
