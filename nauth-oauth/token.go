package oauth

import (
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"nasa/naauthz"
)

const (
	MaxTokenBytes    = 96 << 10
	MaxHeaderBytes   = 4096
	MaxClaimsBytes   = 64 << 10
	MaxIssuerBytes   = 2048
	MaxAudienceBytes = 1024
	MaxAudiences     = 128
)

var (
	ErrPolicyInvalid        = errors.New("oauth: invalid token verification policy")
	ErrTokenMalformed       = errors.New("oauth: malformed access token")
	ErrTokenDecode          = errors.New("oauth: invalid access token encoding or claims")
	ErrHeaderUnsupported    = errors.New("oauth: unsupported access token header")
	ErrAlgorithmNotAllowed  = errors.New("oauth: access token algorithm not allowed")
	ErrNotAccessToken       = errors.New("oauth: token type is not at+jwt")
	ErrIssuerMismatch       = errors.New("oauth: access token issuer mismatch")
	ErrAudienceMismatch     = errors.New("oauth: access token audience mismatch")
	ErrExpired              = errors.New("oauth: access token expired or missing expiry")
	ErrNotYetValid          = errors.New("oauth: access token not yet valid")
	ErrIssuedInFuture       = errors.New("oauth: access token issued in future")
	ErrKeyNotFound          = errors.New("oauth: access token signing key not found")
	ErrSignatureInvalid     = errors.New("oauth: access token signature invalid")
	ErrVerifiedTokenInvalid = errors.New("oauth: verified token unavailable")
)

type TokenPolicy struct {
	ExpectedIssuer    string
	ExpectedAudience  string
	AllowedAlgorithms []string
	LeewaySeconds     uint64
}

// Verifier 固定原受信公钥域和完整访问策略，不从token头选择新的算法或远程来源。
type Verifier struct {
	state *verifierState
}

type verifierState struct {
	admission  *atomic.Bool
	stopSignal <-chan struct{}
	keys       *keySetState
	registry   *keyRegistryState
	fresh      *freshKeyRegistryState
	generation uint64
	issuer     string
	audience   string
	leeway     uint64
}

// VerifiedToken 仅在签名及全部访问策略通过后形成，不保留原token、签名或任意未知claims。
type VerifiedToken struct {
	state *verifiedTokenState
}

type verifiedTokenState struct {
	principal     naauthz.Principal
	issuer        string
	audiences     []string
	kid           string
	keyGeneration uint64
	times         TokenTimes
	binding       *tokenRequestBinding
}

type TokenTimes struct {
	ExpiresAt    uint64
	NotBefore    uint64
	HasNotBefore bool
	IssuedAt     uint64
	HasIssuedAt  bool
}

type TokenProvenance struct {
	Issuer        string
	Audiences     []string
	KeyID         string
	KeyGeneration uint64
}

// NewVerifier 业务作用：在接收token之前固定原受检公钥集合及唯一RS256访问策略，拒绝隐式信任缺省。
// 参数说明：
// - keys：宿主已确认来源的受检公钥集合，nil或零值拒绝。
// - policy：精确issuer/audience、必须仅为RS256的算法目录及显式秒级时钟容差。
// 返回：固定策略与独立停止域的校验器；声明失败无半份策略，不调用网络、时钟回调或全局认证安装。
func NewVerifier(keys *KeySet, policy TokenPolicy) (*Verifier, error) {
	if keys == nil || keys.state == nil {
		return nil, ErrPolicyInvalid
	}
	if err := ValidateTokenPolicy(policy); err != nil {
		return nil, err
	}
	return &Verifier{state: &verifierState{
		admission: new(atomic.Bool),
		keys:      keys.state,
		issuer:    strings.Clone(policy.ExpectedIssuer),
		audience:  strings.Clone(policy.ExpectedAudience),
		leeway:    policy.LeewaySeconds,
	}}, nil
}

// ValidateTokenPolicy 业务作用：让装配先确认完整访问策略，不用虚构token或公钥触发验证。
// 参数说明：
// - policy：原发行方、受众、单项RS256白名单与显式容差。
// 返回：策略元数据完整时nil；不创建Principal、执行密码学、读取时钟或进行网络IO。
func ValidateTokenPolicy(policy TokenPolicy) error {
	if !policyText(policy.ExpectedIssuer, MaxIssuerBytes) || !policyText(policy.ExpectedAudience, MaxAudienceBytes) || len(policy.AllowedAlgorithms) != 1 || policy.AllowedAlgorithms[0] != "RS256" {
		return ErrPolicyInvalid
	}
	return nil
}

// Validate 业务作用：让装配入口确认原校验器的策略和公钥来源完整，区分配置可用性与实际令牌授权事实。
// 参数说明: 无。
// 返回：当前来源完整且有期信任域仍新鲜时nil；零值或失效拒绝，不验证token、不保证后续时刻仍就绪。
func (v *Verifier) Validate() error {
	if v == nil || v.state == nil {
		return ErrPolicyInvalid
	}
	state := v.state
	if err := state.checkAdmission(); err != nil {
		return err
	}
	if state.fresh != nil {
		_, err := state.fresh.acquire()
		return err
	}
	if state.registry != nil {
		if frame := state.registry.current.Load(); frame == nil || frame.keys == nil {
			return ErrKeySetInvalid
		}
		return nil
	}
	if state.keys == nil {
		return ErrKeySetInvalid
	}
	return nil
}

// policyText 业务作用：保持明确策略身份有界、非空且按UTF8原文匹配，不自动修整信任范围。
// 参数说明：
// - value：固定issuer或audience。
// - limit：对应字段的最大字节数。
// 返回：预算内、编码完整且非空白时true。
func policyText(value string, limit int) bool {
	return len(value) <= limit && utf8.ValidString(value) && strings.TrimSpace(value) != ""
}

// VerifyAccessToken 业务作用：将同一原JWT的受限解析、可信kid选钥、RS256验签和完整访问策略绑定后才建立主体。
// 参数说明：
// - token：原始三段JWT文本，最多MaxTokenBytes，不得先解码后重编码替代签名输入。
// - now：宿主可信token业务时钟，按epoch秒判断；不能替代有期信任域自身的真实单调新鲜度时钟。
// 返回：全部通过后的不可变已验证token；结构、签名、策略或有期证据失效均不交付主体，不执行取钥。
func (v *Verifier) VerifyAccessToken(token string, now time.Time) (*VerifiedToken, error) {
	if v == nil || v.state == nil {
		return nil, ErrPolicyInvalid
	}
	state := v.state
	if err := state.checkAdmission(); err != nil {
		return nil, err
	}
	var evidence *freshKeyFrame
	if state.fresh != nil {
		frame, err := state.fresh.acquire()
		if err != nil {
			return nil, err
		}
		evidence = frame
		original := *state
		original.keys, original.generation = frame.keys, frame.generation
		state = &original
	} else if state.registry != nil {
		// 每次验证只固定一个当前帧，随后的轮换不能更换本次验签的key或代次归属。
		frame := state.registry.current.Load()
		if frame == nil {
			return nil, ErrKeySetInvalid
		}
		original := *state
		original.keys, original.generation = frame.keys, frame.generation
		state = &original
	}
	if len(token) > MaxTokenBytes {
		return nil, ErrCapacity
	}
	headerPart, rest, found := strings.Cut(token, ".")
	if !found {
		return nil, ErrTokenMalformed
	}
	claimsPart, signaturePart, found := strings.Cut(rest, ".")
	if !found || headerPart == "" || claimsPart == "" || signaturePart == "" || strings.Contains(signaturePart, ".") {
		return nil, ErrTokenMalformed
	}
	headerBytes, err := tokenSegment(headerPart, MaxHeaderBytes)
	if err != nil {
		return nil, err
	}
	header, err := decodeObject(headerBytes, MaxHeaderBytes)
	if err != nil {
		return nil, tokenParseError(err)
	}
	algorithm, ok := header["alg"].(string)
	if !ok {
		return nil, ErrTokenDecode
	}
	// 只允许构造时固定的算法；未知critical、压缩及未编码payload语义不能进入普通JWT验签路径。
	if algorithm != "RS256" {
		return nil, ErrAlgorithmNotAllowed
	}
	for _, name := range []string{"crit", "b64", "zip"} {
		if _, exists := header[name]; exists {
			return nil, ErrHeaderUnsupported
		}
	}
	kid, ok := header["kid"].(string)
	if !ok || !validKeyID(kid) {
		return nil, ErrKeyNotFound
	}
	key, exists := state.keys.keys[kid]
	if !exists {
		return nil, ErrKeyNotFound
	}
	claimsBytes, err := tokenSegment(claimsPart, MaxClaimsBytes)
	if err != nil {
		return nil, err
	}
	claims, err := decodeObject(claimsBytes, MaxClaimsBytes)
	if err != nil {
		return nil, tokenParseError(err)
	}
	signature, err := tokenSegment(signaturePart, MaxRSABits/8)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256([]byte(token[:len(headerPart)+1+len(claimsPart)]))
	if rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature) != nil {
		return nil, ErrSignatureInvalid
	}
	// 只有原始输入签名确认后才检查并交付访问事实，解析得到的任意claims不能直接构造身份。
	typ, _ := header["typ"].(string)
	if !strings.EqualFold(typ, "at+jwt") {
		return nil, ErrNotAccessToken
	}
	verified, err := state.validateClaims(claims, kid, now)
	if err != nil {
		return nil, err
	}
	// 交付原验证输入与时刻的私有摘要，跨层provider不能将另一条token或旧验证时刻的事实用于本次输入。
	verified.state.binding = newTokenRequestBinding(token, now, state, evidence)
	if state.fresh != nil {
		// 实际计算不能越过原期限或不可逆停止后继续交付主体，不以新帧时间为旧验签续期。
		if err := state.fresh.recheck(evidence); err != nil {
			return nil, err
		}
	}
	// 实际签名与结果摘要完成后复验原停止域，停止先于交付生效，不能用已算完的主体继续发布。
	if err := state.checkAdmission(); err != nil {
		return nil, err
	}
	return verified, nil
}

// tokenSegment 业务作用：在解码分配前限制每段协议容量，并拒绝标准库宽容接受的换行或非规范编码。
// 参数说明：
// - encoded：原JWT中的单段无填充Base64url。
// - limit：对应段解码后允许的最大字节数。
// 返回：规范解码的完整原段；容量或编码不成立时拒绝，不返回部分字节。
func tokenSegment(encoded string, limit int) ([]byte, error) {
	if len(encoded) > base64.RawURLEncoding.EncodedLen(limit) {
		return nil, ErrCapacity
	}
	for _, char := range encoded {
		if !(char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' || char >= '0' && char <= '9' || char == '-' || char == '_') {
			return nil, ErrTokenDecode
		}
	}
	body, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || len(body) == 0 {
		return nil, ErrTokenDecode
	}
	if len(body) > limit {
		return nil, ErrCapacity
	}
	return body, nil
}

// tokenParseError 业务作用：把严格JSON结果收敛到固定token诊断，不转交字段名称、正文或标准库错误。
// 参数说明：
// - err：组件私有JSON解析结果。
// 返回：容量保持ErrCapacity，其余固定ErrTokenDecode，不保存原错误链。
func tokenParseError(err error) error {
	if err == ErrCapacity {
		return ErrCapacity
	}
	return ErrTokenDecode
}

// validateClaims 业务作用：在已确认签名的原声明上核对issuer、受众、时间及授权材料，拒绝跨别名覆盖身份。
// 参数说明：
// - claims：同一原JWT经严格JSON解码的完整声明。
// - kid：原受信集合中实际验签的密钥身份。
// - now：宿主交付的可信当前时刻。
// 返回：只有完整访问策略与主体预算通过时交付VerifiedToken，不保留未知声明或原token。
func (v *verifierState) validateClaims(claims map[string]any, kid string, now time.Time) (*VerifiedToken, error) {
	issuer, err := optionalString(claims, "iss")
	if err != nil {
		return nil, err
	}
	if issuer == nil || *issuer != v.issuer {
		return nil, ErrIssuerMismatch
	}
	audiences, err := tokenAudiences(claims["aud"])
	if err != nil {
		return nil, err
	}
	matched := false
	for _, audience := range audiences {
		matched = matched || audience == v.audience
	}
	if !matched {
		return nil, ErrAudienceMismatch
	}
	expiry, hasExpiry, err := tokenTime(claims, "exp")
	if err != nil {
		return nil, err
	}
	nbf, hasNBF, err := tokenTime(claims, "nbf")
	if err != nil {
		return nil, err
	}
	iat, hasIAT, err := tokenTime(claims, "iat")
	if err != nil {
		return nil, err
	}
	nowSeconds := uint64(0)
	if seconds := now.Unix(); seconds > 0 {
		nowSeconds = uint64(seconds)
	}
	if !hasExpiry || nowSeconds >= saturatingSeconds(expiry, v.leeway) {
		return nil, ErrExpired
	}
	if hasNBF && saturatingSeconds(nowSeconds, v.leeway) < nbf {
		return nil, ErrNotYetValid
	}
	if hasIAT && saturatingSeconds(nowSeconds, v.leeway) < iat {
		return nil, ErrIssuedInFuture
	}
	principal, err := tokenPrincipal(claims)
	if err != nil {
		return nil, err
	}
	return &VerifiedToken{state: &verifiedTokenState{
		principal:     *principal,
		issuer:        v.issuer,
		audiences:     audiences,
		kid:           strings.Clone(kid),
		keyGeneration: v.generation,
		times: TokenTimes{
			ExpiresAt:    expiry,
			NotBefore:    nbf,
			HasNotBefore: hasNBF,
			IssuedAt:     iat,
			HasIssuedAt:  hasIAT,
		},
	}}, nil
}

// optionalString 业务作用：按精确字段名读取可选文本，不能把错误类型静默转换成缺失声明。
// 参数说明：
// - claims：同一已解码对象。
// - name：组件固定声明名称。
// 返回：缺失或null为nil，字符串保留原文，其它类型固定拒绝。
func optionalString(claims map[string]any, name string) (*string, error) {
	value, exists := claims[name]
	if !exists || value == nil {
		return nil, nil
	}
	text, ok := value.(string)
	if !ok {
		return nil, ErrTokenDecode
	}
	return &text, nil
}

// tokenAudiences 业务作用：冻结有界单值或数组受众，不因错误元素而忽略部分访问范围。
// 参数说明：
// - value：原aud声明，缺失或null表示没有受众。
// 返回：独立原文列表，最多MaxAudiences项且各最多MaxAudienceBytes；类型或容量失败拒绝整份token。
func tokenAudiences(value any) ([]string, error) {
	if value == nil {
		return []string{}, nil
	}
	var entries []any
	if text, ok := value.(string); ok {
		entries = []any{text}
	} else {
		var ok bool
		entries, ok = value.([]any)
		if !ok {
			return nil, ErrTokenDecode
		}
	}
	if len(entries) > MaxAudiences {
		return nil, ErrCapacity
	}
	result := make([]string, len(entries))
	for index, entry := range entries {
		text, ok := entry.(string)
		if !ok {
			return nil, ErrTokenDecode
		}
		if len(text) > MaxAudienceBytes {
			return nil, ErrCapacity
		}
		result[index] = strings.Clone(text)
	}
	return result, nil
}

// tokenTime 业务作用：保持整数epoch秒的精确uint64范围，拒绝浮点、指数、负数和静默舍入。
// 参数说明：
// - claims：原声明对象。
// - name：exp、nbf或iat固定名称。
// 返回：原整数及存在事实；缺失或null为不存在，非整数或越界固定拒绝。
func tokenTime(claims map[string]any, name string) (uint64, bool, error) {
	value, exists := claims[name]
	if !exists || value == nil {
		return 0, false, nil
	}
	number, ok := value.(json.Number)
	if !ok {
		return 0, false, ErrTokenDecode
	}
	seconds, err := strconv.ParseUint(string(number), 10, 64)
	if err != nil {
		return 0, false, ErrTokenDecode
	}
	return seconds, true, nil
}

// saturatingSeconds 业务作用：让时间容差扩大到uint64边界时保持封闭比较，不因加法回绕改变时间身份。
// 参数说明：
// - base：原epoch秒或时间声明。
// - extra：显式配置的容差秒数。
// 返回：精确和或uint64最大值，不转换成浮点或time.Duration。
func saturatingSeconds(base, extra uint64) uint64 {
	if extra > ^uint64(0)-base {
		return ^uint64(0)
	}
	return base + extra
}

// tokenPrincipal 业务作用：只把通过签名及访问策略的原身份和scope交付授权层，并拒绝tenant别名冲突。
// 参数说明：
// - claims：同一已验证JWT的完整原声明。
// 返回：受naauthz主体预算约束的不可变Principal，不补身份、不自动授予缺失scope。
func tokenPrincipal(claims map[string]any) (*naauthz.Principal, error) {
	subject, err := optionalString(claims, "sub")
	if err != nil {
		return nil, err
	}
	clientID, err := optionalString(claims, "client_id")
	if err != nil {
		return nil, err
	}
	var tenant *string
	hasTenant := false
	for _, name := range []string{"tenant", "tenant_id", "tid"} {
		if _, exists := claims[name]; !exists {
			continue
		}
		// 两个别名即使值相同或null也不代表单个身份声明，禁止后值覆盖租户边界。
		if hasTenant {
			return nil, ErrTokenDecode
		}
		hasTenant = true
		tenant, err = optionalString(claims, name)
		if err != nil {
			return nil, err
		}
	}
	scope, err := optionalString(claims, "scope")
	if err != nil {
		return nil, err
	}
	scopes := []string{}
	if scope != nil {
		for value := range strings.FieldsSeq(*scope) {
			if len(scopes) == naauthz.MaxPrincipalScopes {
				return nil, ErrCapacity
			}
			scopes = append(scopes, value)
		}
	}
	principal, err := naauthz.NewPrincipal(naauthz.PrincipalConfig{
		Subject:  subject,
		ClientID: clientID,
		Tenant:   tenant,
		Scopes:   scopes,
	})
	if err != nil {
		if err == naauthz.ErrCapacity {
			return nil, ErrCapacity
		}
		return nil, ErrTokenDecode
	}
	return principal, nil
}

// Principal 业务作用：交付已验证token的原不可变主体，供路由与对象授权继续使用。
// 参数说明: 无。
// 返回：独立主体句柄；nil或零值token拒绝，不把未验证或缺席状态当作可信匿名token。
func (t *VerifiedToken) Principal() (*naauthz.Principal, error) {
	if t == nil || t.state == nil {
		return nil, ErrVerifiedTokenInvalid
	}
	principal := t.state.principal
	return &principal, nil
}

// Times 业务作用：交付原token通过验证时的整数时间声明与可选存在事实，供宿主控制后续使用。
// 参数说明: 无。
// 返回：独立时间副本；不重新校验当前时刻，也不授予跨请求的持续权限，零值token拒绝。
func (t *VerifiedToken) Times() (TokenTimes, error) {
	if t == nil || t.state == nil {
		return TokenTimes{}, ErrVerifiedTokenInvalid
	}
	return t.state.times, nil
}

// Provenance 业务作用：向授权宿主交付本次验签固定的发行方、完整受众和实际选钥身份。
// 参数说明: 无。
// 返回：含独立受众列表的原事实；KeyGeneration为原登记帧代次，直接KeySet校验为0；字段不是网络、租约或fencing权威。
func (t *VerifiedToken) Provenance() (TokenProvenance, error) {
	if t == nil || t.state == nil {
		return TokenProvenance{}, ErrVerifiedTokenInvalid
	}
	return TokenProvenance{
		Issuer:        t.state.issuer,
		Audiences:     append([]string{}, t.state.audiences...),
		KeyID:         t.state.kid,
		KeyGeneration: t.state.keyGeneration,
	}, nil
}

// String 业务作用：默认格式化不展开可信策略、公钥或token材料。
// 参数说明: 无。
// 返回：固定类型摘要，不执行验签。
func (v Verifier) String() string {
	return "oauth.Verifier"
}

// GoString 业务作用：详细格式化同样保持可信策略与公钥私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v Verifier) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历可信发行方、受众或公钥材料。
// 参数说明: 无。
// 返回：固定摘要，不调用外部来源或业务时钟。
func (v Verifier) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：默认格式化不展开已验证主体、声明或选钥身份。
// 参数说明: 无。
// 返回：固定类型摘要，不重新判断访问权限。
func (t VerifiedToken) String() string {
	return "oauth.VerifiedToken"
}

// GoString 业务作用：详细格式化同样保持已验证材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (t VerifiedToken) GoString() string {
	return t.String()
}

// LogValue 业务作用：结构化日志不遍历原主体、时间声明或受众列表。
// 参数说明: 无。
// 返回：固定摘要，不延长token有效期。
func (t VerifiedToken) LogValue() slog.Value {
	return slog.StringValue(t.String())
}
