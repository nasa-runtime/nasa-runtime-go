package napp

import (
	"context"
	"net/netip"
)

// useHTTPRegistrationTarget 业务作用：把写入者约束到同一应用真实监听及原资格目录。
// 参数说明：
// - ctx：组件准备限时。
// - scope：当前组件拥有的依赖作用域。
// - listenerOwner：实际 HTTP 监听的组件名。
// - eligibilityOwner：同一应用提供登记资格的组件名。
// - probeRequired：注册依赖远端主动 HTTP 检查时，要求此监听绑定原探针。
// - invalid：当前后端对无效注册绑定的稳定分类。
// - bind：在依赖准备作用域内冻结实际远端身份。
// 返回：同一监听和资格成功绑定时为 nil，替代或错配的权威拒绝。
func useHTTPRegistrationTarget(ctx context.Context, scope *Scope, listenerOwner, eligibilityOwner string, probeRequired bool, invalid error, bind func(*httpServerInfo, *DiscoveryEligibility) error) error {
	info, err := Lookup[HTTPServerInfo](scope, listenerOwner, HTTPServerInfoResource)
	if err != nil {
		return err
	}
	var listener *httpServerInfo
	if err := info.Use(ctx, func(value HTTPServerInfo) error {
		listener, _ = value.(*httpServerInfo)
		if listener == nil || listener.gate != scope.gate || probeRequired && listener.discoveryOwner != eligibilityOwner {
			// 仅真实同代监听可作为广告端点；主动 HTTP 检查还必须由原监听回答。
			return invalid
		}
		return nil
	}); err != nil {
		return err
	}
	return useDiscoveryRegistrationEligibility(ctx, scope, eligibilityOwner, invalid, func(source *DiscoveryEligibility) error {
		return bind(listener, source)
	})
}

// useDiscoveryRegistrationEligibility 业务作用：只从同应用的原资格组件取得用于实际注册的本地权威。
// 参数说明：
// - ctx：准备期的原预算。
// - scope：当前注册组件声明的真实依赖范围。
// - eligibilityOwner：声明该目标的资格组件。
// - invalid：当前注册类型用于表示权威错配的业务错误。
// - bind：在原资源借用期内接收已验证的本地资格。
// 返回：使用同代原权威才可绑定；借用失败或来源不匹配时拒绝。
func useDiscoveryRegistrationEligibility(ctx context.Context, scope *Scope, eligibilityOwner string, invalid error, bind func(*DiscoveryEligibility) error) error {
	app := scope.directory.application
	source, err := Lookup[*DiscoveryEligibility](scope, eligibilityOwner, DiscoveryEligibilityResource)
	if err != nil {
		return err
	}
	return source.Use(ctx, func(value *DiscoveryEligibility) error {
		if value == nil || value.app != app || value.owner != eligibilityOwner {
			// 别的应用或组件的健康证据不能让当前监听获得发布权。
			return invalid
		}
		return bind(value)
	})
}

// discoveryAdvertisedAddress 业务作用：从已绑定监听和宿主显式覆盖生成固定的外部发布端点。
// 参数说明：
// - listener：本应用当前实际绑定的端点。
// - ip：可用的广告 IP 覆盖，零值沿用实际监听。
// - port：固定广告端口，零值沿用实际监听端口。
// 返回：写入者后续核验和摘流使用的同一端点。
func discoveryAdvertisedAddress(listener netip.AddrPort, ip netip.Addr, port uint16) netip.AddrPort {
	if !ip.IsValid() {
		ip = listener.Addr()
	}
	if port == 0 {
		port = listener.Port()
	}
	return netip.AddrPortFrom(ip, port)
}
