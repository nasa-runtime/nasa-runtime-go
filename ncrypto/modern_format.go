package ncrypto

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"log/slog"
	"math"
	"strings"
)

const (
	ModernFormatNC2                  = "NC2"
	ModernFormatNC1                  = "NC1"
	ModernDefaultMemoryKiB    uint32 = 65536
	ModernDefaultIterations   uint32 = 3
	ModernDefaultParallelism  uint32 = 4
	ModernMinMemoryKiB        uint32 = 65536
	ModernMaxMemoryKiB        uint32 = 131072
	ModernMinIterations       uint32 = 3
	ModernMaxIterations       uint32 = 6
	ModernMinParallelism      uint32 = 1
	ModernMaxParallelism      uint32 = 8
	ModernMinPBKDF2Iterations uint32 = 100000
	ModernMaxPBKDF2Iterations uint32 = 10000000
	ModernSaltBytes                  = 16
	ModernNonceBytes                 = 12
	ModernTagBytes                   = 16
	ModernMaxPlaintextBytes          = 16 << 20
	ModernMaxAADBytes                = 64 << 10
	ModernMaxPasswordBytes           = 1024
	ModernMaxTokenBytes              = 24 << 20
)

var ErrModernToken = errors.New("crypto: invalid modern token envelope")
var ErrModernParameters = errors.New("crypto: modern KDF parameters outside allowed bounds")
var ErrModernInputLimit = errors.New("crypto: modern input capacity exceeded")
var ErrModernAAD = errors.New("crypto: modern associated data rejected")

type ModernParameters struct {
	MemoryKiB   uint32
	Iterations  uint32
	Parallelism uint32
}

// ModernEnvelope 只保存受检但尚未认证的NC1或NC2密文结构，不证明口令、AAD、身份或明文有效。
type ModernEnvelope struct {
	state *modernEnvelopeState
}

type modernEnvelopeState struct {
	format     string
	parameters ModernParameters
	salt       [ModernSaltBytes]byte
	nonce      [ModernNonceBytes]byte
	ciphertext []byte
}

// ModernEnvelopeInfo 是未认证的成本与规模投影，不能作为业务授权或已解密证据。
type ModernEnvelopeInfo struct {
	Format          string
	Parameters      ModernParameters
	CiphertextBytes int
}

// DefaultModernParameters 业务作用：为新写入NC2选择固定的Argon2id成本，不从待解密token自动降低默认强度。
// 参数说明: 无。
// 返回：65536KiB内存、3轮及并行度4，不分配KDF工作区或取得口令。
func DefaultModernParameters() ModernParameters {
	return ModernParameters{
		MemoryKiB:   ModernDefaultMemoryKiB,
		Iterations:  ModernDefaultIterations,
		Parallelism: ModernDefaultParallelism,
	}
}

// Validate 业务作用：在Argon2id分配和计算前限制原成本声明，防止降级或不可信参数扩大工作。
// 参数说明: 无。
// 返回：内存65536至131072KiB、轮数3至6且并行度1至8时nil；不运行KDF，不证明密文或来源可信。
func (p ModernParameters) Validate() error {
	if p.MemoryKiB < ModernMinMemoryKiB || p.MemoryKiB > ModernMaxMemoryKiB || p.Iterations < ModernMinIterations || p.Iterations > ModernMaxIterations || p.Parallelism < ModernMinParallelism || p.Parallelism > ModernMaxParallelism {
		return ErrModernParameters
	}
	return nil
}

// ParseModernToken 业务作用：在任何KDF前完整限定NC1或NC2结构、十进制成本及规范Base64url密文，不尝试旧算法回退。
// 参数说明：
// - token：完整自描述密文，最多24MiB，不执行trim、百分号解码或其它来源读取。
// 返回：独立未认证结构；未知前缀、段数、成本、编码或长度失败无部分结果，不解密、不派生密钥或执行IO。
func ParseModernToken(token string) (*ModernEnvelope, error) {
	if len(token) > ModernMaxTokenBytes {
		return nil, ErrModernInputLimit
	}
	// 只产生固定数量的段，密集点号不能把单份输入放大成无界切片。
	parts := strings.SplitN(token, ".", 8)
	if len(parts) == 0 || parts[0] != ModernFormatNC1 && parts[0] != ModernFormatNC2 {
		return nil, ErrModernToken
	}
	state := &modernEnvelopeState{format: parts[0]}
	saltIndex := 0
	if state.format == ModernFormatNC1 {
		if len(parts) != 5 {
			return nil, ErrModernToken
		}
		iterations, err := modernDecimal(parts[1])
		if err != nil || iterations < ModernMinPBKDF2Iterations || iterations > ModernMaxPBKDF2Iterations {
			return nil, ErrModernParameters
		}
		state.parameters.Iterations = iterations
		saltIndex = 2
	} else {
		if len(parts) != 7 {
			return nil, ErrModernToken
		}
		memory, memoryErr := modernDecimal(parts[1])
		iterations, iterationErr := modernDecimal(parts[2])
		parallelism, parallelismErr := modernDecimal(parts[3])
		state.parameters = ModernParameters{
			MemoryKiB:   memory,
			Iterations:  iterations,
			Parallelism: parallelism,
		}
		if memoryErr != nil || iterationErr != nil || parallelismErr != nil || state.parameters.Validate() != nil {
			return nil, ErrModernParameters
		}
		saltIndex = 4
	}
	if len(parts[saltIndex]) != 22 || len(parts[saltIndex+1]) != 16 {
		return nil, ErrModernToken
	}
	salt, err := modernSegment(parts[saltIndex], ModernSaltBytes)
	if err != nil || len(salt) != ModernSaltBytes {
		return nil, ErrModernToken
	}
	nonce, err := modernSegment(parts[saltIndex+1], ModernNonceBytes)
	if err != nil || len(nonce) != ModernNonceBytes {
		return nil, ErrModernToken
	}
	if len(parts[saltIndex+2]) < base64.RawURLEncoding.EncodedLen(ModernTagBytes) {
		return nil, ErrModernToken
	}
	ciphertext, err := modernSegment(parts[saltIndex+2], ModernMaxPlaintextBytes+ModernTagBytes)
	if err != nil {
		return nil, err
	}
	if len(ciphertext) < ModernTagBytes {
		return nil, ErrModernToken
	}
	copy(state.salt[:], salt)
	copy(state.nonce[:], nonce)
	state.ciphertext = ciphertext
	return &ModernEnvelope{state: state}, nil
}

// modernDecimal 业务作用：保留原协议u32十进制解析语义，在每步累加前拒绝溢出，不把字符串长度变成KDF成本。
// 参数说明：
// - text：原参数文本，允许原协议的前导加号及零，不允许负号、空白、指数或非ASCII数字。
// 返回：完整u32数值；格式或溢出固定拒绝，实际成本上下界继续由对应协议门禁判断。
func modernDecimal(text string) (uint32, error) {
	if len(text) != 0 && text[0] == '+' {
		text = text[1:]
	}
	if text == "" {
		return 0, ErrModernParameters
	}
	var number uint32
	for index := 0; index < len(text); index++ {
		if text[index] < '0' || text[index] > '9' {
			return 0, ErrModernParameters
		}
		digit := uint32(text[index] - '0')
		if number > (math.MaxUint32-digit)/10 {
			return 0, ErrModernParameters
		}
		number = number*10 + digit
	}
	return number, nil
}

// modernSegment 业务作用：在解码分配前限定规范无填充Base64url片段，阻止换行、非零尾位和过大密文绕过门禁。
// 参数说明：
// - text：单个原编码片段，不做空白修整。
// - maximum：当前字段允许的解码后最大字节数。
// 返回：独立完整字节；字符、长度或规范编码失败无部分交付，不调用宽容的兼容解码入口。
func modernSegment(text string, maximum int) ([]byte, error) {
	if len(text) > base64.RawURLEncoding.EncodedLen(maximum) {
		return nil, ErrModernInputLimit
	}
	if len(text)%4 == 1 {
		return nil, ErrModernToken
	}
	for index := 0; index < len(text); index++ {
		char := text[index]
		if !(char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' || char >= '0' && char <= '9' || char == '-' || char == '_') {
			return nil, ErrModernToken
		}
	}
	body, err := base64.RawURLEncoding.Strict().DecodeString(text)
	if err != nil || len(body) > maximum {
		return nil, ErrModernToken
	}
	return body, nil
}

// Info 业务作用：显式读取原未认证token的成本与规模，供宿主在解密前限定工作而不误授予业务信任。
// 参数说明: 无。
// 返回：独立格式、成本和密文字节数；零值拒绝，不交付口令、明文或可变密文引用。
func (e *ModernEnvelope) Info() (ModernEnvelopeInfo, error) {
	if e == nil || e.state == nil {
		return ModernEnvelopeInfo{}, ErrModernToken
	}
	state := e.state
	return ModernEnvelopeInfo{
		Format:          state.format,
		Parameters:      state.parameters,
		CiphertextBytes: len(state.ciphertext),
	}, nil
}

// AssociatedData 业务作用：按原协议把已解析成本、salt、nonce与原外部上下文绑定成认证数据，不把结构解析当作认证成功。
// 参数说明：
// - external：最多64KiB的原业务AAD，NC1必须为空；调用期间不得并发改写。
// 返回：独立协议AAD，NC2包括外部长度的大端u64及完整字节，NC1拒绝非空上下文，不执行AEAD或KDF。
func (e *ModernEnvelope) AssociatedData(external []byte) ([]byte, error) {
	if e == nil || e.state == nil {
		return nil, ErrModernToken
	}
	if len(external) > ModernMaxAADBytes {
		return nil, ErrModernInputLimit
	}
	state := e.state
	if state.format == ModernFormatNC1 {
		// 原NC1没有外部上下文能力，不能接收后再忽略AAD并假装绑定了租户或记录身份。
		if len(external) != 0 {
			return nil, ErrModernAAD
		}
		body := make([]byte, 35)
		copy(body, ModernFormatNC1)
		binary.BigEndian.PutUint32(body[3:7], state.parameters.Iterations)
		copy(body[7:23], state.salt[:])
		copy(body[23:35], state.nonce[:])
		return body, nil
	}
	body := make([]byte, 51+len(external))
	copy(body, ModernFormatNC2)
	binary.BigEndian.PutUint32(body[3:7], state.parameters.MemoryKiB)
	binary.BigEndian.PutUint32(body[7:11], state.parameters.Iterations)
	binary.BigEndian.PutUint32(body[11:15], state.parameters.Parallelism)
	copy(body[15:31], state.salt[:])
	copy(body[31:43], state.nonce[:])
	binary.BigEndian.PutUint64(body[43:51], uint64(len(external)))
	copy(body[51:], external)
	return body, nil
}

// String 业务作用：默认格式化不展开原token、随机量、密文或成本参数。
// 参数说明: 无。
// 返回：固定类型摘要，不解析或解密。
func (e ModernEnvelope) String() string {
	return "ncrypto.ModernEnvelope"
}

// GoString 业务作用：详细格式化同样保护原密文结构，避免隐式诊断保留完整token。
// 参数说明: 无。
// 返回：固定类型摘要。
func (e ModernEnvelope) GoString() string {
	return e.String()
}

// LogValue 业务作用：结构化日志不遍历未认证token或随机量。
// 参数说明: 无。
// 返回：固定摘要，不执行任何密码学工作。
func (e ModernEnvelope) LogValue() slog.Value {
	return slog.StringValue(e.String())
}
