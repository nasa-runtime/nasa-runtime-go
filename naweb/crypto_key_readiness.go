package naweb

import "time"

// CheckActiveRouteKeys 复验冻结密码路由所需的当前 active 密钥。
//
// 业务作用：同一轮只读取一份完整密钥目录，检查其生效时间与剩余额度；只读取权威，不消耗密码调用额度。
// 参数说明:
//   - routes：来自已固定授权目录的 modern-v2 路由。固定租户须有确切密钥环，动态租户须有可用的声明密钥域。
//
// 返回：每个路由均有实际可用的 active 密钥时为 nil；失效目录或缺少权威时返回固定错误。
func (runtime *ModernCryptoRuntime) CheckActiveRouteKeys(routes []ModernCryptoRoute) error {
	if runtime == nil || runtime.state == nil || len(routes) > MaxRouteCount {
		return ErrModernCryptoConfig
	}
	snapshot := runtime.state.config.Keys.state.snapshot.Load()
	if snapshot == nil {
		return ErrModernCryptoKey
	}
	now := time.Now()
	var byScope map[string]bool
	for _, route := range routes {
		if route.FixedTenant != "" {
			ring := snapshot.rings[modernCryptoRingID{tenant: route.FixedTenant, scope: route.KeyScope}]
			if !usableActiveCryptoKey(ring.active, now) {
				return ErrModernCryptoKey
			}
			continue
		}
		if byScope == nil {
			byScope = make(map[string]bool)
			for id, ring := range snapshot.rings {
				if usableActiveCryptoKey(ring.active, now) {
					byScope[id.scope] = true
				}
			}
		}
		if !byScope[route.KeyScope] {
			return ErrModernCryptoKey
		}
	}
	return nil
}

// usableActiveCryptoKey 观察一条 active 密钥当前是否能接受新调用。
//
// 业务作用：时间有效但额度耗尽的密钥不能证明新请求可用，后续实际调用仍独立竞争额度。
// 参数说明:
//   - key：当前只读密钥环中的 active 记录，可能缺席。
//   - now：本轮检查的共同时间。
//
// 返回：有效期与剩余使用额度均通过时为 true。
func usableActiveCryptoKey(key *modernCryptoKeyEntry, now time.Time) bool {
	return key.usableAt(now) && key.history.used.Load() < key.config.MaxInvocations
}
