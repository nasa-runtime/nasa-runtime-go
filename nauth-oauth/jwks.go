package oauth

import (
	"crypto/rsa"
	"encoding/base64"
	"errors"
	"log/slog"
	"math/big"
	"sort"
	"strings"
	"unicode"
)

const (
	MaxJWKSBytes  = 1 << 20
	MaxKeys       = 128
	MaxKeyIDBytes = 256
	MinRSABits    = 2048
	MaxRSABits    = 4096
)

var (
	ErrDocumentInvalid = errors.New("oauth: invalid JSON document")
	ErrKeySetInvalid   = errors.New("oauth: invalid RSA signing key set")
	ErrCapacity        = errors.New("oauth: input capacity exceeded")
)

// KeySet 保存完整受检的不可变RSA签名公钥，不保留原始JWKS或公开可变rsa.PublicKey指针。
type KeySet struct {
	state *keySetState
}

type keySetState struct {
	keys map[string]*rsa.PublicKey
	ids  []string
}

// NewKeySet 业务作用：在使用任何候选密钥前验证完整JWKS，只有全部满足签名用途和RSA结构才交付集合。
// 参数说明：
// - body：宿主已确认可信来源的原JWKS正文，调用期间不得修改；结构受检不证明来源身份。
// 返回：独立不可变集合；字节、JSON、数量、重复kid或任一不可用密钥失败均拒绝整份，不跳过错误项。
func NewKeySet(body []byte) (*KeySet, error) {
	return newKeySet(body, MaxKeys)
}

// newKeySet 业务作用：让固定远程来源进一步收紧密钥数量，在构造任何RSA候选前拒绝完整输入超额。
// 参数说明：
// - body：已经取得且调用期间不修改的完整JWKS正文。
// - limit：当前来源允许的密钥数，必须在1至MaxKeys之间。
// 返回：完整受检集合；来源预算无效或任意材料失败不返回部分集合。
func newKeySet(body []byte, limit int) (*KeySet, error) {
	if limit <= 0 || limit > MaxKeys {
		return nil, ErrKeySetInvalid
	}
	root, err := decodeObject(body, MaxJWKSBytes)
	if err != nil {
		return nil, err
	}
	entries, ok := root["keys"].([]any)
	if !ok || len(entries) == 0 {
		return nil, ErrKeySetInvalid
	}
	if len(entries) > limit {
		return nil, ErrCapacity
	}
	state := &keySetState{
		keys: make(map[string]*rsa.PublicKey, len(entries)),
		ids:  make([]string, 0, len(entries)),
	}
	for _, entry := range entries {
		object, ok := entry.(map[string]any)
		if !ok {
			return nil, ErrKeySetInvalid
		}
		id, ok := object["kid"].(string)
		if !ok || !validKeyID(id) || object["kty"] != "RSA" {
			return nil, ErrKeySetInvalid
		}
		if _, exists := state.keys[id]; exists {
			return nil, ErrKeySetInvalid
		}
		for name, expected := range map[string]string{
			"alg": "RS256",
			"use": "sig",
		} {
			if value, exists := object[name]; exists && value != nil && value != expected {
				return nil, ErrKeySetInvalid
			}
		}
		if operations, exists := object["key_ops"]; exists {
			list, ok := operations.([]any)
			if !ok || len(list) != 1 || list[0] != "verify" {
				return nil, ErrKeySetInvalid
			}
		}
		// Resource Server只接收公开验证材料，私钥参数不能进入该信任集合或后续归档。
		for _, name := range []string{"d", "p", "q", "dp", "dq", "qi", "oth"} {
			if _, exists := object[name]; exists {
				return nil, ErrKeySetInvalid
			}
		}
		modulus, err := keyComponent(object, "n", MaxRSABits/8)
		if err != nil {
			return nil, err
		}
		exponent, err := keyComponent(object, "e", 4)
		if err != nil {
			return nil, err
		}
		n := new(big.Int).SetBytes(modulus)
		e := new(big.Int).SetBytes(exponent)
		if n.BitLen() < MinRSABits || n.BitLen() > MaxRSABits || n.Bit(0) == 0 || !e.IsUint64() || e.Uint64() < 3 || e.Uint64() > 2147483647 || e.Bit(0) == 0 {
			return nil, ErrKeySetInvalid
		}
		id = strings.Clone(id)
		state.keys[id] = &rsa.PublicKey{
			N: n,
			E: int(e.Uint64()),
		}
		state.ids = append(state.ids, id)
	}
	sort.Strings(state.ids)
	return &KeySet{state: state}, nil
}

// validKeyID 业务作用：保持kid精确匹配及有界身份，禁止空白身份和控制字符进入密钥目录。
// 参数说明：
// - id：由严格JSON解码的原kid，不trim或转换大小写。
// 返回：非空白、最多MaxKeyIDBytes且无Unicode控制字符时true。
func validKeyID(id string) bool {
	return len(id) <= MaxKeyIDBytes && strings.TrimSpace(id) != "" && !strings.ContainsFunc(id, unicode.IsControl)
}

// keyComponent 业务作用：读取规范的无填充Base64url无符号整数，避免多个字节表示隐式改变密钥身份。
// 参数说明：
// - object：当前完整受检JWK对象。
// - name：组件固定使用的n或e参数名称。
// - maxBytes：该整数解码后的最大字节数，分配前先按编码规模拒绝。
// 返回：非空且无前导零的原整数；类型、编码、容量或规范性不成立时拒绝整份集合。
func keyComponent(object map[string]any, name string, maxBytes int) ([]byte, error) {
	encoded, ok := object[name].(string)
	if !ok || encoded == "" || len(encoded) > base64.RawURLEncoding.EncodedLen(maxBytes) {
		return nil, ErrKeySetInvalid
	}
	// 标准库可忽略换行，协议整数必须先限定为确切Base64url字母表，不能借宽容解码改变原文。
	for _, char := range encoded {
		if !(char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' || char >= '0' && char <= '9' || char == '-' || char == '_') {
			return nil, ErrKeySetInvalid
		}
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || len(decoded) == 0 || len(decoded) > maxBytes || decoded[0] == 0 {
		return nil, ErrKeySetInvalid
	}
	return decoded, nil
}

// KeyIDs 业务作用：供宿主审计受信集合的完整kid目录，而不暴露可变RSA公钥或材料正文。
// 参数说明: 无。
// 返回：按原UTF8字节排序的独立列表；nil或零值集合拒绝，不以空集合代替失效来源。
func (s *KeySet) KeyIDs() ([]string, error) {
	if s == nil || s.state == nil {
		return nil, ErrKeySetInvalid
	}
	return append([]string{}, s.state.ids...), nil
}

// String 业务作用：默认格式化不展开kid、公钥或来源材料。
// 参数说明: 无。
// 返回：固定类型摘要，不查询外部来源。
func (s KeySet) String() string {
	return "oauth.KeySet"
}

// GoString 业务作用：详细格式化同样保持信任材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s KeySet) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构化日志不遍历RSA材料或密钥标识。
// 参数说明: 无。
// 返回：固定摘要，不触发来源读取或验签。
func (s KeySet) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
