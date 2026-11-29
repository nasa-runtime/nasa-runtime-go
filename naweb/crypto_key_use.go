package naweb

import (
	"crypto/rand"
	"math"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"nasa/ncrypto"
)

// ModernCryptoRouteContext 保存本次请求实际使用的受信域和转义后的完整目标。
type ModernCryptoRouteContext struct {
	TenantScope string
	KeyScope    string
	Audience    string
	Method      string
	Target      string
}

// ModernCryptoAuthenticatedRequest 是请求认证后可以使用原密钥封装一次响应的凭据。
type ModernCryptoAuthenticatedRequest struct {
	state *modernCryptoRequestState
}

type modernCryptoRequestState struct {
	owner     *modernCryptoKeyRegistryState
	key       *modernCryptoKeyEntry
	route     ModernCryptoRouteContext
	requestID [16]byte
	sealed    atomic.Bool
}

// OpenRequest 业务作用：由可信域选择原主密钥，核对原信封并把已认证请求绑定到原密钥快照。
// 参数说明：
// - envelope：已经过大小和结构校验的信封。
// - route：宿主认证取得的租户及真实 HTTP 入口字段。
// - at：本次请求用于判断密钥时效的固定时刻。
// 返回：完整明文及一次响应凭据；任何门禁失败均不交付正文。报文时间窗与重放占位由上层执行。
func (registry *ModernCryptoKeyRegistry) OpenRequest(envelope ModernCryptoEnvelope, route ModernCryptoRouteContext, at time.Time) ([]byte, *ModernCryptoAuthenticatedRequest, error) {
	if registry == nil || registry.state == nil || !route.valid() || !validModernCryptoKeyID(envelope.KeyID) || len(envelope.Ciphertext) < modernCryptoTagBytes {
		return nil, nil, ErrModernCryptoConfig
	}
	state := registry.state
	snapshot := state.snapshot.Load()
	if snapshot == nil {
		return nil, nil, ErrModernCryptoConfig
	}
	id := modernCryptoRingID{
		tenant: route.TenantScope,
		scope:  route.KeyScope,
	}
	entry := snapshot.rings[id].keys[envelope.KeyID]
	// 任何 KDF 或 AEAD 前必须消耗原快照上的密码调用额度，认证失败也不能归还次数。
	if !entry.consume(at) {
		return nil, nil, ErrModernCryptoKey
	}
	aad, err := BuildModernCryptoAAD(route.aad(envelope, ModernCryptoRequest, nil))
	if err != nil {
		return nil, nil, err
	}
	key, err := ncrypto.DeriveWebAEADKey(entry.config.Material.master[:], "request", route.TenantScope, route.KeyScope, envelope.KeyID)
	if err != nil {
		return nil, nil, ErrModernCryptoKey
	}
	defer clear(key[:])
	plaintext, err := ncrypto.DecryptWebAEAD(key[:], envelope.Nonce[:], envelope.Ciphertext, aad)
	if err != nil {
		return nil, nil, ErrModernCryptoAuthentication
	}
	return plaintext, &ModernCryptoAuthenticatedRequest{
		state: &modernCryptoRequestState{
			owner:     state,
			key:       entry,
			route:     route,
			requestID: envelope.RequestID,
		},
	}, nil
}

// SealResponse 业务作用：只用已认证请求持有的原 kid、域及 rid 封装业务响应。
// 参数说明：
// - request：本注册表此前产生并通过上层时间窗及重放检查的原凭据。
// - status：实际发给客户端的 HTTP 状态。
// - plaintext：按响应预算限制后的完整业务正文。
// - at：本次加密的实际时刻，写入响应并复核原密钥有效期。
// 返回：携带原请求关联信息及新 nonce 的密文。凭据只能进入一次封装，失败不交付部分内容。
func (registry *ModernCryptoKeyRegistry) SealResponse(request *ModernCryptoAuthenticatedRequest, status uint16, plaintext []byte, at time.Time) (ModernCryptoEnvelope, error) {
	var envelope ModernCryptoEnvelope
	if registry == nil || registry.state == nil || request == nil || request.state == nil || request.state.owner != registry.state || status < 100 || status > 599 || at.Before(time.Unix(0, 0)) || at.After(time.UnixMilli(math.MaxInt64)) {
		return envelope, ErrModernCryptoConfig
	}
	accepted := request.state
	// 响应继承认证时冻结的密钥，即使轮换已发布也不能切到新 active 或重复使用同一响应凭据。
	if !accepted.sealed.CompareAndSwap(false, true) || !accepted.key.consume(at) {
		return envelope, ErrModernCryptoKey
	}
	envelope.KeyID = accepted.key.config.KeyID
	envelope.RequestID = accepted.requestID
	envelope.TimestampMillis = at.UnixMilli()
	if _, err := rand.Read(envelope.Nonce[:]); err != nil {
		return ModernCryptoEnvelope{}, ErrModernCryptoKey
	}
	route := accepted.route
	aad, err := BuildModernCryptoAAD(route.aad(envelope, ModernCryptoResponse, &status))
	if err != nil {
		return ModernCryptoEnvelope{}, err
	}
	key, err := ncrypto.DeriveWebAEADKey(accepted.key.config.Material.master[:], "response", route.TenantScope, route.KeyScope, envelope.KeyID)
	if err != nil {
		return ModernCryptoEnvelope{}, ErrModernCryptoKey
	}
	defer clear(key[:])
	envelope.Ciphertext, err = ncrypto.EncryptWebAEAD(key[:], envelope.Nonce[:], plaintext, aad)
	if err != nil {
		return ModernCryptoEnvelope{}, ErrModernCryptoKey
	}
	return envelope, nil
}

// valid 业务作用：阻止不明确或过长的可信路由元数据进入密码协议。
// 参数说明: 无。
// 返回：请求使用了有效域、方法和以正斜杠开始的原 target 时为 true。
func (route ModernCryptoRouteContext) valid() bool {
	if !validModernCryptoScope(route.TenantScope) || !validModernCryptoScope(route.KeyScope) || !validModernCryptoScope(route.Audience) ||
		len(route.Method) == 0 || len(route.Method) > 32 || len(route.Target) == 0 || len(route.Target) > 8192 || route.Target[0] != '/' || !utf8.ValidString(route.Target) {
		return false
	}
	for _, char := range route.Method {
		if char < 'A' || char > 'Z' {
			return false
		}
	}
	return true
}

// aad 业务作用：统一在请求与响应的认证数据中使用原路由和同一请求标识。
// 参数说明：
// - envelope：对应 AEAD 操作的信封身份、随机数及时间。
// - direction：本次操作的实际请求或响应方向。
// - status：响应已选的实际状态，请求为空。
// 返回：待构建的固定 AAD 输入，不修改 route 或原信封。
func (route ModernCryptoRouteContext) aad(envelope ModernCryptoEnvelope, direction ModernCryptoDirection, status *uint16) ModernCryptoAADInput {
	return ModernCryptoAADInput{
		Direction:       direction,
		KeyID:           envelope.KeyID,
		TenantScope:     route.TenantScope,
		KeyScope:        route.KeyScope,
		Audience:        route.Audience,
		Method:          route.Method,
		Target:          route.Target,
		RequestID:       envelope.RequestID,
		Nonce:           envelope.Nonce,
		TimestampMillis: envelope.TimestampMillis,
		Status:          status,
	}
}
