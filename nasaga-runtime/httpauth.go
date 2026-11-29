// Package nasaga_runtime 提供 Saga 接入端的协议能力，协调权由 Saga 服务持有。
// HTTP 签名绑定原始请求字节；认证材料不表示业务幂等或远端提交成功。
package nasaga_runtime

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	ProducerHeader  = "x-saga-producer"
	TimestampHeader = "x-saga-timestamp"
	NonceHeader     = "x-saga-nonce"
	SignatureHeader = "x-saga-signature"
)

var (
	ErrAuthConfiguration = errors.New("nasaga: invalid HTTP signing configuration")
	ErrSigningInput      = errors.New("nasaga: invalid HTTP signing input")
	ErrBodyTooLarge      = errors.New("nasaga: HTTP body exceeds configured limit")
)

// HTTPSignerConfig 冻结一条出站信任边，不接受运行中修改身份或密钥。
type HTTPSignerConfig struct {
	Producer     string // 1..128 字节的 ASCII 结构性名称，只允许字母、数字、点、下划线和连字符。
	KeyHex       string // 恰好 64 个小写十六进制字符，解码后为 32 字节密钥；不得记录。
	MaxBodyBytes int    // 签名前允许复制的正文最大字节数，必须为正；空正文仍允许。
}

// HTTPSigner 持有固定 producer 的出站签名权；可并发使用，不负责入站重放防护。
type HTTPSigner struct {
	producer string
	key      [32]byte
	maximum  int
}

// SignedMessage 保存一次尝试的不可变正文和认证字段，不代表业务效果已发生。
type SignedMessage struct {
	producer  string
	path      string
	timestamp int64
	nonce     string
	signature string
	body      []byte
}

// NewHTTPSigner 业务作用：在网络副作用前校验并冻结 producer、密钥和正文容量。
// 参数说明：
// - config：由受信配置提供的单条出站身份与容量，构造后不再读取原配置。
// 返回：可并发使用的签名器；身份、密钥或容量非法时返回脱敏配置错误。
func NewHTTPSigner(config HTTPSignerConfig) (*HTTPSigner, error) {
	if !validStructured(config.Producer) || !lowerHex(config.KeyHex, 64) || config.MaxBodyBytes <= 0 {
		return nil, ErrAuthConfiguration
	}
	decoded, err := hex.DecodeString(config.KeyHex)
	if err != nil {
		return nil, ErrAuthConfiguration
	}
	signer := &HTTPSigner{
		producer: config.Producer,
		maximum:  config.MaxBodyBytes,
	}
	copy(signer.key[:], decoded)
	return signer, nil
}

// Prepare 业务作用：为一次新的 HTTP 尝试生成独立 nonce 和当前时间，并冻结签名正文。
// 参数说明：
// - path：实际接收路由的 URI path，不含 query 或 fragment，不做隐式规范化。
// - body：最终发送的原始字节，nil 表示空正文，调用期间不得并发修改。
// 返回：带新认证字段的不可变消息；输入非法或随机源失败时不生成可发送消息。
// 每次重试必须重新 Prepare，业务身份和原始业务内容保持不变。
func (s *HTTPSigner) Prepare(path string, body []byte) (*SignedMessage, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, fmt.Errorf("nasaga: HTTP nonce generation failed: %w", err)
	}
	return s.Sign(path, time.Now().UnixMilli(), hex.EncodeToString(nonce[:]), body)
}

// Sign 业务作用：对调用方已经确定的一次尝试生成与 Saga HTTP 合同一致的认证快照。
// 参数说明：
// - path：实际 URI path，必须以 / 开头、为合法 UTF-8 且不超过 4096 字节。
// - timestampMillis：非负 Unix 毫秒，采用 Java/Rust 共同可表达的 int64 范围。
// - nonce：本次尝试独占的 32 字符小写十六进制随机身份，不能跨尝试复用。
// - body：完整原始正文；签名前复制，成功后修改输入不影响消息。
// 返回：字段合法且正文未超过配置容量时返回消息；否则拒绝且不暴露密钥或正文。
func (s *HTTPSigner) Sign(path string, timestampMillis int64, nonce string, body []byte) (*SignedMessage, error) {
	if s == nil || s.producer == "" || s.maximum <= 0 {
		return nil, ErrAuthConfiguration
	}
	if !validHTTPPath(path) || timestampMillis < 0 || !lowerHex(nonce, 32) {
		return nil, ErrSigningInput
	}
	// 在复制前裁决正文容量；签名与实际发送必须使用同一份冻结字节。
	if len(body) > s.maximum {
		return nil, ErrBodyTooLarge
	}
	message := &SignedMessage{
		producer:  s.producer,
		path:      path,
		timestamp: timestampMillis,
		nonce:     nonce,
		body:      bytes.Clone(body),
	}
	message.signature = hex.EncodeToString(s.messageMAC(path, timestampMillis, nonce, message.body))
	return message, nil
}

// messageMAC 业务作用：使出站签名与入站验证使用同一 Saga HTTP 原文和凭据合同。
// 参数说明：
// - path：经过边界检查的实际 URI 路径。
// - timestampMillis：认证头表示的原 Unix 毫秒。
// - nonce：本次签名的规范一次性身份。
// - body：完整原始请求体。
// 返回：按共同协议计算的二进制 HMAC-SHA-256，供编码或常数时间比较。
func (s *HTTPSigner) messageMAC(path string, timestampMillis int64, nonce string, body []byte) []byte {
	mac := hmac.New(sha256.New, s.key[:])
	// 域、路径及字段顺序是 wire 合同，正文最后一个原始字节之后不再添加分隔符。
	for _, value := range []string{"nasaga-http-v2", s.producer, path, strconv.FormatInt(timestampMillis, 10), nonce} {
		_, _ = mac.Write([]byte(value))
		_, _ = mac.Write([]byte{'\n'})
	}
	_, _ = mac.Write(body)
	return mac.Sum(nil)
}

// Headers 业务作用：提供与冻结正文配套的认证头，防止调用方改写内部认证快照。
// 参数说明: 无。
// 返回：独立的 HTTP header map；不包含 Content-Type、method 或目标主机授权。
func (m *SignedMessage) Headers() http.Header {
	header := make(http.Header, 4)
	header.Set(ProducerHeader, m.producer)
	header.Set(TimestampHeader, strconv.FormatInt(m.timestamp, 10))
	header.Set(NonceHeader, m.nonce)
	header.Set(SignatureHeader, m.signature)
	return header
}

// Body 业务作用：取得签名覆盖的原始正文，不把内部切片修改权交给调用方。
// 参数说明: 无。
// 返回：正文的独立副本；发送时必须使用这些字节，不能重新序列化。
func (m *SignedMessage) Body() []byte {
	return bytes.Clone(m.body)
}

// Path 业务作用：提供与认证头绑定的精确路由，便于发送前复验目标。
// 参数说明: 无。
// 返回：未经 trim、转义或清理的签名 path，不含主机信任证明。
func (m *SignedMessage) Path() string {
	return m.path
}

// String 业务作用：允许观察签名器身份而不通过默认格式化泄漏密钥。
// 参数说明: 无。
// 返回：固定 producer 和容量摘要，不包含凭据材料。
func (s HTTPSigner) String() string {
	return fmt.Sprintf("nasaga.HTTPSigner{producer:%s,max_body_bytes:%d}", s.producer, s.maximum)
}

// GoString 业务作用：使结构化格式化沿用脱敏的签名器投影。
// 参数说明: 无。
// 返回：与 String 相同的非敏感摘要。
func (s HTTPSigner) GoString() string {
	return s.String()
}

// String 业务作用：观察认证消息容量时避免把正文和可重放的认证头写入日志。
// 参数说明: 无。
// 返回：仅包含 producer 与正文字节数的摘要。
func (m SignedMessage) String() string {
	return fmt.Sprintf("nasaga.SignedMessage{producer:%s,body_bytes:%d}", m.producer, len(m.body))
}

// GoString 业务作用：使详细格式化也不展开签名消息的敏感字段。
// 参数说明: 无。
// 返回：与 String 相同的非敏感摘要。
func (m SignedMessage) GoString() string {
	return m.String()
}

// validStructured 业务作用：限制路由和认证使用的逻辑名称具有唯一、无控制字符的表示。
// 参数说明：
// - value：不做隐式规范化的原始结构性名称。
// 返回：符合 Saga 结构性名称字节集合与长度时为 true。
func validStructured(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

// lowerHex 业务作用：拒绝密钥和 nonce 的大小写别名或长度漂移。
// 参数说明：
// - value：待校验的文本。
// - length：协议规定的精确 ASCII 字符数。
// 返回：长度准确且仅含小写十六进制字符时为 true。
func lowerHex(value string, length int) bool {
	if len(value) != length {
		return false
	}
	for i := 0; i < len(value); i++ {
		if !(value[i] >= '0' && value[i] <= '9' || value[i] >= 'a' && value[i] <= 'f') {
			return false
		}
	}
	return true
}

// validHTTPPath 业务作用：保证签名目标是有界 URI 路径，避免控制字符改变认证字段边界。
// 参数说明：
// - path：调用方提供的实际 URI path。
// 返回：合法 UTF-8、绝对路径且不含 query、fragment 或空白控制字节时为 true。
func validHTTPPath(path string) bool {
	if len(path) == 0 || len(path) > 4096 || path[0] != '/' || !utf8.ValidString(path) || strings.ContainsAny(path, "?#") {
		return false
	}
	for i := 0; i < len(path); i++ {
		if path[i] <= 0x20 || path[i] == 0x7f {
			return false
		}
	}
	return true
}
