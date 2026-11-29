package naweb

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// LegacyCryptoMediaType 是显式历史端点使用的 JSON 信封媒体类型。
const LegacyCryptoMediaType = "application/json"

var (
	ErrLegacyCryptoConfig   = errors.New("naweb: invalid legacy crypto configuration")
	ErrLegacyCryptoWire     = errors.New("naweb: invalid legacy crypto request")
	ErrLegacyCryptoLimit    = errors.New("naweb: legacy crypto size limit exceeded")
	ErrLegacyCryptoKey      = errors.New("naweb: legacy crypto key unavailable")
	ErrLegacyCryptoResponse = errors.New("naweb: invalid legacy crypto response")
)

// LegacyCryptoLimits 限制显式历史兼容的单次编码和解码。
type LegacyCryptoLimits struct {
	MaxRequestEnvelopeBytes    int
	MaxResponseEnvelopeBytes   int
	MaxRequestCiphertextBytes  int
	MaxResponseCiphertextBytes int
	MaxRequestPlaintextBytes   int
	MaxResponsePlaintextBytes  int
	MaxStringBytes             int
	MaxJSONDepth               int
}

// LegacyAESKey 是兼容旧客户端的密钥句柄。复制句柄继续使用同一份额度。
type LegacyAESKey struct {
	state *legacyCryptoKeyState
}

type legacyCryptoAlgorithm uint8

const (
	legacyCryptoAES legacyCryptoAlgorithm = iota
	legacyCryptoRSA
	legacyCryptoRSAAES
)

type legacyCryptoKeyState struct {
	algorithm      legacyCryptoAlgorithm
	material       string
	notBefore      time.Time
	expires        time.Time
	maxInvocations uint64
	used           *atomic.Uint64
}

// LegacyCryptoProtocol 使用一个当前密钥和至多一个只读历史密钥处理 legacy-v1 信封。
// 此协议以兼容历史客户端为目的，信封与明文响应头字段不提供认证或重放保护。
type LegacyCryptoProtocol struct {
	active   *legacyCryptoKeyState
	previous *legacyCryptoKeyState
	limits   LegacyCryptoLimits
}

// LegacyAESProtocol 是 NewLegacyAESProtocol 返回的 AES 兼容协议。
type LegacyAESProtocol = LegacyCryptoProtocol

// LegacyCryptoExchange 持有本次处理固定的原密钥，用于封装同一次业务响应。
type LegacyCryptoExchange struct {
	key    *legacyCryptoKeyState
	limits LegacyCryptoLimits
}

// LegacyAESExchange 是 AES 兼容请求建立的原响应凭据。
type LegacyAESExchange = LegacyCryptoExchange

// DefaultLegacyCryptoLimits 返回普通 JSON 兼容端点的默认字节限制。
//
// 业务作用：为请求信封、密文、明文及响应各阶段提供明确的解析上限。
// 参数说明: 无。
// 返回：返回可直接用于构造协议的单次限制。
func DefaultLegacyCryptoLimits() LegacyCryptoLimits {
	return LegacyCryptoLimits{
		MaxRequestEnvelopeBytes:    1_100_000,
		MaxResponseEnvelopeBytes:   2_097_152,
		MaxRequestCiphertextBytes:  786_432,
		MaxResponseCiphertextBytes: 1_572_864,
		MaxRequestPlaintextBytes:   524_288,
		MaxResponsePlaintextBytes:  1_048_576,
		MaxStringBytes:             1_100_000,
		MaxJSONDepth:               64,
	}
}

// NewLegacyAESKey 构造旧 AES 协议的密钥句柄。
//
// 业务作用：在启用兼容端点之前检查密钥内容，并为该密钥建立独立的有限调用额度。
// 参数说明:
//   - material：历史客户端使用的 UTF-8 原始密钥字节。
//   - notBefore：最早使用时间，零值不设置起点。
//   - expires：到期时间，零值不设置到期日。
//   - maxInvocations：该句柄的解密尝试与响应加密共用的最大调用次数。
//
// 返回：参数有效时返回持有独立密钥副本的句柄，非法时返回配置错误。
func NewLegacyAESKey(material []byte, notBefore, expires time.Time, maxInvocations uint64) (*LegacyAESKey, error) {
	switch len(material) {
	case 16, 24, 32:
	default:
		return nil, ErrLegacyCryptoConfig
	}
	if !utf8.Valid(material) || maxInvocations == 0 || (!notBefore.IsZero() && !expires.IsZero() && !notBefore.Before(expires)) {
		return nil, ErrLegacyCryptoConfig
	}
	return &LegacyAESKey{
		state: &legacyCryptoKeyState{
			algorithm:      legacyCryptoAES,
			material:       string(material),
			notBefore:      notBefore,
			expires:        expires,
			maxInvocations: maxInvocations,
			used:           new(atomic.Uint64),
		},
	}, nil
}

// NewLegacyAESProtocol 显式构造 legacy-v1 的 AES 兼容协议。
//
// 业务作用：冻结密钥候选和单次资源限制，禁止扩大无 kid 信封的试解范围。
// 参数说明:
//   - active：当前优先尝试的密钥。
//   - previous：至多一个可用于迁移期间试解的历史密钥，可为空。
//   - limits：本协议冻结的单次资源限制。
//
// 返回：配置有效时返回可用协议；密钥重复、缺失或超限时拒绝。
func NewLegacyAESProtocol(active, previous *LegacyAESKey, limits LegacyCryptoLimits) (*LegacyAESProtocol, error) {
	if active == nil {
		return nil, ErrLegacyCryptoConfig
	}
	var historical *legacyCryptoKeyState
	if previous != nil {
		if previous.state == nil {
			return nil, ErrLegacyCryptoConfig
		}
		historical = previous.state
	}
	return newLegacyCryptoProtocol(active.state, historical, limits)
}

// newLegacyCryptoProtocol 冻结拥有相同协议算法的固定候选。
//
// 业务作用：无 kid 兼容协议只允许一个当前候选及一个有限历史候选。
// 参数说明:
//   - active：当前优先选择的原密钥状态。
//   - previous：可选历史密钥状态。
//   - limits：本次安装的固定单次上限。
//
// 返回：候选和资源合同有效时返回协议，重复密钥或不同算法配置拒绝。
func newLegacyCryptoProtocol(active, previous *legacyCryptoKeyState, limits LegacyCryptoLimits) (*LegacyCryptoProtocol, error) {
	if active == nil || !limits.valid() {
		return nil, ErrLegacyCryptoConfig
	}
	if previous != nil && (previous.algorithm != active.algorithm || previous.material == active.material) {
		return nil, ErrLegacyCryptoConfig
	}
	return &LegacyCryptoProtocol{
		active:   active,
		previous: previous,
		limits:   limits,
	}, nil
}

// valid 检查单次协议资源配置是否可用于有界解析。
//
// 业务作用：在接收任何信封之前拒绝无界或相互矛盾的资源参数。
// 参数说明: 无。
// 返回：每个字节限制和最大 JSON 深度均有效时返回 true。
func (limits LegacyCryptoLimits) valid() bool {
	for _, value := range []int{
		limits.MaxRequestEnvelopeBytes,
		limits.MaxResponseEnvelopeBytes,
		limits.MaxRequestCiphertextBytes,
		limits.MaxResponseCiphertextBytes,
		limits.MaxRequestPlaintextBytes,
		limits.MaxResponsePlaintextBytes,
		limits.MaxStringBytes,
	} {
		if value < 1 || value > 64<<20 {
			return false
		}
	}
	return limits.MaxRequestPlaintextBytes <= limits.MaxRequestCiphertextBytes &&
		limits.MaxResponsePlaintextBytes <= limits.MaxResponseCiphertextBytes &&
		limits.MaxJSONDepth >= 1 && limits.MaxJSONDepth <= 128
}

// OpenRequest 打开一个严格的 legacy-v1 请求信封。
//
// 业务作用：只在固定候选中解开完整业务 JSON，并为响应持有成功使用的原密钥。
// 参数说明:
//   - body：客户端发来的完整 legacy-v1 JSON 信封。
//   - now：本次开始处理时的系统时间，用于核对密钥有效期。
//
// 返回：成功返回独立的 JSON 字节和响应凭据；格式、额度或密文错误时均不返回明文。
func (protocol *LegacyCryptoProtocol) OpenRequest(body []byte, now time.Time) ([]byte, *LegacyCryptoExchange, error) {
	if protocol == nil || protocol.active == nil || now.IsZero() {
		return nil, nil, ErrLegacyCryptoConfig
	}
	limits := protocol.limits
	if len(body) > limits.MaxRequestEnvelopeBytes {
		return nil, nil, ErrLegacyCryptoLimit
	}
	fields, ok := legacyCryptoObject(body, "data", "aes")
	if !ok {
		return nil, nil, ErrLegacyCryptoWire
	}
	ciphertext, ok := legacyCiphertextText(fields["data"])
	if !ok {
		return nil, nil, ErrLegacyCryptoWire
	}
	var auxiliary string
	if protocol.active.algorithm == legacyCryptoRSAAES {
		auxiliary, ok = legacyCiphertextText(fields["aes"])
		if !ok {
			return nil, nil, ErrLegacyCryptoWire
		}
		if !limits.validRequestCiphertextLength(auxiliary) {
			return nil, nil, ErrLegacyCryptoLimit
		}
	} else if _, present := fields["aes"]; present {
		return nil, nil, ErrLegacyCryptoWire
	}
	if !limits.validRequestCiphertextLength(ciphertext) {
		return nil, nil, ErrLegacyCryptoLimit
	}
	// 底层历史解密要求规范 Base64；错误拼写和其它解密失败使用相同的候选顺序与使用额度。
	isBase64 := isLegacyCiphertextBase64(ciphertext) && (auxiliary == "" || isLegacyCiphertextBase64(auxiliary))
	for _, key := range [...]*legacyCryptoKeyState{protocol.active, protocol.previous} {
		if key != protocol.active && (key == nil || !key.usableAt(now)) {
			break
		}
		// 当前钥匙成功即结束，历史钥匙仅在真正试解时计数；当前密钥不可用时拒绝发起。
		if !key.begin(now) {
			return nil, nil, ErrLegacyCryptoKey
		}
		if !isBase64 {
			continue
		}
		plaintext, err := key.decrypt(ciphertext, auxiliary)
		if err != nil {
			continue
		}
		if len(plaintext) > limits.MaxRequestPlaintextBytes {
			return nil, nil, ErrLegacyCryptoLimit
		}
		result := []byte(plaintext)
		status := modernCryptoJSONStatus(result, limits.MaxJSONDepth)
		if status != 0 {
			clear(result)
			if status == http.StatusRequestEntityTooLarge {
				return nil, nil, ErrLegacyCryptoLimit
			}
			return nil, nil, ErrLegacyCryptoWire
		}
		return result, &LegacyCryptoExchange{
			key:    key,
			limits: limits,
		}, nil
	}
	return nil, nil, ErrLegacyCryptoWire
}

// SealResponse 将 BaseResponse 中的非空 data 写成历史协议密文。
//
// 业务作用：保持旧客户端的业务码及消息合同，使用本次交换已经固定的密钥。
// 参数说明:
//   - body：业务处理器生成的完整 JSON 响应。
//   - now：封装响应时的系统时间，用于复验密钥有效性。
//
// 返回：成功返回完整响应信封；结构、大小或加密失败时不交付部分响应或明文 data。
func (exchange *LegacyCryptoExchange) SealResponse(body []byte, now time.Time) ([]byte, error) {
	if exchange == nil || exchange.key == nil || now.IsZero() {
		return nil, ErrLegacyCryptoConfig
	}
	if len(body) > exchange.limits.MaxResponsePlaintextBytes {
		return nil, ErrLegacyCryptoLimit
	}
	fields, ok := legacyCryptoObject(body, "code", "msg", "aes", "data")
	if !ok {
		return nil, ErrLegacyCryptoResponse
	}
	code, err := strconv.ParseInt(string(fields["code"]), 10, 32)
	msg := fields["msg"]
	aes := fields["aes"]
	if err != nil || (len(msg) != 0 && msg[0] != '"' && string(msg) != "null") || (len(aes) != 0 && string(aes) != "null") {
		return nil, ErrLegacyCryptoResponse
	}
	data := fields["data"]
	var wrapped string
	if len(data) != 0 && string(data) != "null" {
		var compact bytes.Buffer
		if err := json.Compact(&compact, data); err != nil {
			return nil, ErrLegacyCryptoResponse
		}
		defer clear(compact.Bytes())
		// 只给需要加密的 data 消耗一次原密钥额度，到期或配额用尽时不能交付明文。
		if !exchange.key.begin(now) {
			return nil, ErrLegacyCryptoKey
		}
		ciphertext, auxiliary, err := exchange.key.encrypt(compact.String())
		if err != nil {
			return nil, ErrLegacyCryptoResponse
		}
		if len(ciphertext) > exchange.limits.MaxResponseCiphertextBytes {
			return nil, ErrLegacyCryptoLimit
		}
		data = strconv.AppendQuote(nil, ciphertext)
		wrapped = auxiliary
	}
	envelope, err := json.Marshal(struct {
		Code int32           `json:"code"`
		Msg  json.RawMessage `json:"msg,omitempty"`
		AES  string          `json:"aes,omitempty"`
		Data json.RawMessage `json:"data,omitempty"`
	}{
		Code: int32(code),
		Msg:  msg,
		AES:  wrapped,
		Data: data,
	})
	if err != nil {
		return nil, ErrLegacyCryptoResponse
	}
	if len(envelope) > exchange.limits.MaxResponseEnvelopeBytes {
		return nil, ErrLegacyCryptoLimit
	}
	return envelope, nil
}

// usableAt 检查历史密钥是否在生效时间内。
//
// 业务作用：阻止新操作使用尚未生效或已到期的密钥。
// 参数说明:
//   - now：对应密码操作开始时读取的系统时刻。
//
// 返回：在有效时间内返回 true。
func (key *legacyCryptoKeyState) usableAt(now time.Time) bool {
	return (key.notBefore.IsZero() || !now.Before(key.notBefore)) && (key.expires.IsZero() || now.Before(key.expires))
}

// availableAt 审计原密钥当前能否开始新的密码操作。
//
// 业务作用：路由安装、响应密钥选择及轮换使用同一有效期和累计额度。
// 参数说明:
//   - now：本次审计读取的系统时刻。
//
// 返回：处于有效期且原调用额度尚有余额时为真，不消费额度。
func (key *legacyCryptoKeyState) availableAt(now time.Time) bool {
	return key.usableAt(now) && key.used.Load() < key.maxInvocations
}

// begin 为一次实际密码操作取得不可退回的密钥额度。
//
// 业务作用：把试解和响应加密计入同一个进程内的密钥使用上限。
// 参数说明:
//   - now：操作发生时的系统时刻。
//
// 返回：密钥有效且尚有配额时扣减一项并返回 true。
func (key *legacyCryptoKeyState) begin(now time.Time) bool {
	if !key.usableAt(now) {
		return false
	}
	for {
		used := key.used.Load()
		if used >= key.maxInvocations {
			return false
		}
		if key.used.CompareAndSwap(used, used+1) {
			return true
		}
	}
}

// legacyCiphertextText 取得严格信封中的可解码文本。
//
// 业务作用：将 JSON null、缺席字段与明确的字符串区分开。
// 参数说明:
//   - raw：待核对的原 JSON 字段。
//
// 返回：字段为合法字符串时返回其值及 true。
func legacyCiphertextText(raw json.RawMessage) (string, bool) {
	if len(raw) < 2 || raw[0] != '"' {
		return "", false
	}
	var text string
	err := json.Unmarshal(raw, &text)
	return text, err == nil
}

// validRequestCiphertextLength 在解码前检查外层文本长度和保守解码预算。
//
// 业务作用：防止密文或密钥包装超出单次协议的在场字节责任。
// 参数说明:
//   - text：标准 Base64 形式的历史密文文本。
//
// 返回：文本非空且满足两个上限时返回 true。
func (limits LegacyCryptoLimits) validRequestCiphertextLength(text string) bool {
	return len(text) > 0 && len(text) <= limits.MaxStringBytes && ((len(text)+3)/4)*3 <= limits.MaxRequestCiphertextBytes
}

// isLegacyCiphertextBase64 检查当前字段采用规范标准 Base64。
//
// 业务作用：让各历史算法以相同方式识别密文和包装文本。
// 参数说明:
//   - text：已通过资源边界的 Base64 字段。
//
// 返回：无换行且末位及填充编码合法时返回 true。
func isLegacyCiphertextBase64(text string) bool {
	if strings.ContainsAny(text, "\r\n") {
		return false
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(text)
	clear(raw)
	return err == nil
}

// legacyCryptoObject 读取具有有限固定字段的单个 JSON 对象。
//
// 业务作用：避免重复字段、未知字段或尾随实体改变密码信封的解释。
// 参数说明:
//   - body：已经过外层字节限制的原 JSON。
//   - allowed：协议允许的确切字段名。
//
// 返回：成功返回各字段的原 JSON，格式歧义时返回 false 并丢弃字段。
func legacyCryptoObject(body []byte, allowed ...string) (map[string]json.RawMessage, bool) {
	if !utf8.Valid(body) {
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	first, err := decoder.Token()
	if err != nil || first != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]json.RawMessage, len(allowed))
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, false
		}
		name, ok := token.(string)
		if !ok || !slices.Contains(allowed, name) {
			return nil, false
		}
		if _, duplicate := fields[name]; duplicate {
			return nil, false
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return nil, false
		}
		fields[name] = raw
	}
	last, err := decoder.Token()
	if err != nil || last != json.Delim('}') {
		return nil, false
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, false
	}
	return fields, true
}
