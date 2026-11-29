package naweb

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strings"
	"unicode/utf8"
)

const (
	// ModernCryptoMediaType 是 modern-v2 请求及响应信封的媒体类型。
	ModernCryptoMediaType = "application/vnd.nasa.crypto+json;v=2"
	modernCryptoAlgorithm = "A256GCM"
	modernCryptoTagBytes  = 16
)

var (
	ErrModernCryptoWire      = errors.New("naweb: invalid modern crypto envelope")
	ErrModernCryptoWireLimit = errors.New("naweb: modern crypto wire size limit exceeded")
	ErrModernCryptoConfig    = errors.New("naweb: invalid modern crypto configuration")
)

// ModernCryptoDirection 是 modern-v2 AAD 中的固定方向标记。
type ModernCryptoDirection byte

const (
	ModernCryptoRequest  ModernCryptoDirection = 1
	ModernCryptoResponse ModernCryptoDirection = 2
)

// ModernCryptoWireLimits 是单条信封在读取、解码及编码时使用的字节上限。
type ModernCryptoWireLimits struct {
	MaxEnvelopeBytes   int
	MaxCiphertextBytes int
	MaxStringBytes     int
}

// ModernCryptoEnvelope 保存解码后的公开信封字段和拥有的密文字节；其内容仍需身份及 AEAD 校验。
type ModernCryptoEnvelope struct {
	KeyID           string
	RequestID       [16]byte
	Nonce           [12]byte
	TimestampMillis int64
	Ciphertext      []byte
}

// ModernCryptoAADInput 是调用方从协议、实际 HTTP 请求和本地路由配置重建的认证字段。
type ModernCryptoAADInput struct {
	Direction       ModernCryptoDirection
	KeyID           string
	TenantScope     string
	KeyScope        string
	Audience        string
	Method          string
	Target          string
	RequestID       [16]byte
	Nonce           [12]byte
	TimestampMillis int64
	Status          *uint16
}

// BuildModernCryptoAAD 业务作用：构造跨端一致的认证字节，绑定原路由、方向、请求标识及响应状态。
// 参数说明：
// - input：可信身份及路由字段、原转义 target 和信封固定字段；请求置空 Status，响应提供实际状态。
// 返回：独立 AAD 字节；方向与状态不匹配、字段编码无效或长度不能表示时返回配置错误。
func BuildModernCryptoAAD(input ModernCryptoAADInput) ([]byte, error) {
	switch input.Direction {
	case ModernCryptoRequest:
		if input.Status != nil {
			return nil, ErrModernCryptoConfig
		}
	case ModernCryptoResponse:
		if input.Status == nil {
			return nil, ErrModernCryptoConfig
		}
	default:
		return nil, ErrModernCryptoConfig
	}
	aad := []byte("nasa-web-crypto")
	aad = append(aad, 2, byte(input.Direction))
	fields := [...]string{
		modernCryptoAlgorithm,
		input.KeyID,
		input.TenantScope,
		input.KeyScope,
		input.Audience,
		input.Method,
		input.Target,
	}
	// 原 HTTP 路径、转义和查询顺序都参与认证，字段以字节计长，不在这里归一化。
	for _, field := range fields {
		if uint64(len(field)) > math.MaxUint32 || !utf8.ValidString(field) {
			return nil, ErrModernCryptoConfig
		}
		aad = binary.BigEndian.AppendUint32(aad, uint32(len(field)))
		aad = append(aad, field...)
	}
	aad = append(aad, input.RequestID[:]...)
	aad = append(aad, input.Nonce[:]...)
	aad = binary.BigEndian.AppendUint64(aad, uint64(input.TimestampMillis))
	if input.Status != nil {
		aad = binary.BigEndian.AppendUint16(aad, *input.Status)
	}
	return aad, nil
}

// ParseModernCryptoEnvelope 业务作用：在查找密钥和执行密码计算前严格校验七字段信封及各级大小。
// 参数说明：
// - body：已按单请求预算取得的完整信封字节。
// - limits：该方向的信封、密文及单字段限制。
// 返回：合法结构及新分配的密文；格式、尺寸或配置错误时返回零值，解析成功不代表密文已经认证。
func ParseModernCryptoEnvelope(body []byte, limits ModernCryptoWireLimits) (ModernCryptoEnvelope, error) {
	var result ModernCryptoEnvelope
	if !limits.valid() {
		return result, ErrModernCryptoConfig
	}
	if len(body) > limits.MaxEnvelopeBytes {
		return result, ErrModernCryptoWireLimit
	}
	if !utf8.Valid(body) {
		return result, ErrModernCryptoWire
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return result, ErrModernCryptoWire
	}
	// 标准结构体解码会接受重复字段及大小写别名；逐字段读取才能确保认证层只看到一个解释。
	fields := make(map[string]json.Token, 7)
	for decoder.More() {
		name, err := decoder.Token()
		field, nameOK := name.(string)
		if err != nil || !nameOK || fields[field] != nil {
			return result, ErrModernCryptoWire
		}
		switch field {
		case "v", "alg", "kid", "rid", "nonce", "ts", "data":
		default:
			return result, ErrModernCryptoWire
		}
		value, err := decoder.Token()
		if err != nil {
			return result, ErrModernCryptoWire
		}
		if field == "ts" || field == "v" {
			if _, ok := value.(json.Number); !ok {
				return result, ErrModernCryptoWire
			}
		} else {
			content, ok := value.(string)
			if !ok || content == "" {
				return result, ErrModernCryptoWire
			}
			if len(content) > limits.MaxStringBytes {
				return result, ErrModernCryptoWireLimit
			}
		}
		fields[field] = value
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') || len(fields) != 7 {
		return result, ErrModernCryptoWire
	}
	if _, err := decoder.Token(); err != io.EOF {
		return result, ErrModernCryptoWire
	}
	if fields["v"] != json.Number("2") || fields["alg"] != modernCryptoAlgorithm {
		return result, ErrModernCryptoWire
	}
	keyID := fields["kid"].(string)
	if !validModernCryptoKeyID(keyID) {
		return result, ErrModernCryptoWire
	}
	timestamp, err := fields["ts"].(json.Number).Int64()
	if err != nil {
		return result, ErrModernCryptoWire
	}
	requestID, err := decodeModernCryptoBase64(fields["rid"].(string), len(result.RequestID), len(result.RequestID))
	if err != nil {
		return result, ErrModernCryptoWire
	}
	nonce, err := decodeModernCryptoBase64(fields["nonce"].(string), len(result.Nonce), len(result.Nonce))
	if err != nil {
		return result, ErrModernCryptoWire
	}
	ciphertext, err := decodeModernCryptoBase64(fields["data"].(string), modernCryptoTagBytes, limits.MaxCiphertextBytes)
	if err != nil {
		return result, err
	}
	result.KeyID = keyID
	result.TimestampMillis = timestamp
	copy(result.RequestID[:], requestID)
	copy(result.Nonce[:], nonce)
	result.Ciphertext = ciphertext
	return result, nil
}

// EncodeModernCryptoEnvelope 业务作用：把已加密的载荷装成固定的七字段协议报文，供 HTTP 发送方使用。
// 参数说明：
// - envelope：原方向密文及完整的七字段信封材料，Ciphertext 包含标签。
// - limits：发送方向的信封、密文及单字段限制。
// 返回：独立紧凑 JSON 字节；字段或大小不合同时无部分输出，无密码学操作。
func EncodeModernCryptoEnvelope(envelope ModernCryptoEnvelope, limits ModernCryptoWireLimits) ([]byte, error) {
	if !limits.valid() {
		return nil, ErrModernCryptoConfig
	}
	if !validModernCryptoKeyID(envelope.KeyID) || len(envelope.Ciphertext) < modernCryptoTagBytes {
		return nil, ErrModernCryptoWire
	}
	// Base64URL 会使字节数增加约三分之一。先按上限拒绝再分配 Base64 和 JSON。
	dataBytes := uint64(len(envelope.Ciphertext))
	encodedBytes := dataBytes/3*4 + (dataBytes%3*4+2)/3
	if len(envelope.Ciphertext) > limits.MaxCiphertextBytes || len(envelope.KeyID) > limits.MaxStringBytes ||
		encodedBytes > uint64(limits.MaxStringBytes) || encodedBytes > uint64(limits.MaxEnvelopeBytes) {
		return nil, ErrModernCryptoWireLimit
	}
	base64url := base64.RawURLEncoding
	wire := struct {
		Version         int    `json:"v"`
		Algorithm       string `json:"alg"`
		KeyID           string `json:"kid"`
		RequestID       string `json:"rid"`
		Nonce           string `json:"nonce"`
		TimestampMillis int64  `json:"ts"`
		Ciphertext      string `json:"data"`
	}{
		Version:         2,
		Algorithm:       modernCryptoAlgorithm,
		KeyID:           envelope.KeyID,
		RequestID:       base64url.EncodeToString(envelope.RequestID[:]),
		Nonce:           base64url.EncodeToString(envelope.Nonce[:]),
		TimestampMillis: envelope.TimestampMillis,
		Ciphertext:      base64url.EncodeToString(envelope.Ciphertext),
	}
	encoded, err := json.Marshal(wire)
	if err != nil {
		return nil, ErrModernCryptoWire
	}
	if len(encoded) > limits.MaxEnvelopeBytes {
		return nil, ErrModernCryptoWireLimit
	}
	return encoded, nil
}

// valid 业务作用：核对信封方向的长度配置可以容纳最小完整密码报文。
// 参数说明: 无。
// 返回：各长度上限满足标签、固定编码和缓冲区关系时为 true。
func (limits ModernCryptoWireLimits) valid() bool {
	return limits.MaxCiphertextBytes >= modernCryptoTagBytes && limits.MaxEnvelopeBytes >= limits.MaxCiphertextBytes &&
		limits.MaxStringBytes >= base64.RawURLEncoding.EncodedLen(modernCryptoTagBytes)
}

// validModernCryptoKeyID 业务作用：约束公开 kid 至密钥环支持的定位字符，禁止把信封内容解释为外部键路径。
// 参数说明：
// - kid：待核对的公开标识。
// 返回：1 到 128 个 ASCII 字母、数字、连字符、下划线或点时为 true。
func validModernCryptoKeyID(kid string) bool {
	if len(kid) == 0 || len(kid) > 128 {
		return false
	}
	for index := range len(kid) {
		char := kid[index]
		if !(char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' || char >= '0' && char <= '9' || char == '-' || char == '_' || char == '.') {
			return false
		}
	}
	return true
}

// decodeModernCryptoBase64 业务作用：禁止 Base64URL 别名，并在分配目标前约束实际解码字节。
// 参数说明：
// - value：完整无填充协议字段。
// - minimum：最小二进制字节数。
// - maximum：最大二进制字节数。
// 返回：规范编码且长度合规时返回新字节；否则返回固定格式或大小错误。
func decodeModernCryptoBase64(value string, minimum, maximum int) ([]byte, error) {
	encoding := base64.RawURLEncoding.Strict()
	count := encoding.DecodedLen(len(value))
	if count > maximum {
		return nil, ErrModernCryptoWireLimit
	}
	if count < minimum || strings.ContainsAny(value, "=\r\n") {
		return nil, ErrModernCryptoWire
	}
	decoded, err := encoding.DecodeString(value)
	if err != nil {
		return nil, ErrModernCryptoWire
	}
	return decoded, nil
}
