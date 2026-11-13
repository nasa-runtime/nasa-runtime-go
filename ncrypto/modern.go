package ncrypto

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"runtime"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/crypto/argon2"
)

var ErrModernPassword = errors.New("crypto: modern password rejected")
var ErrModernEntropy = errors.New("crypto: modern secure entropy unavailable")
var ErrModernCrypto = errors.New("crypto: modern cryptography unavailable")
var ErrModernAuthentication = errors.New("crypto: modern authentication failed")
var ErrModernText = errors.New("crypto: modern plaintext is not UTF-8")

// EncryptModern 业务作用：以固定Argon2id及AES-256-GCM协议保护UTF-8业务正文，所有新密文只写NC2。
// 参数说明：
// - content：最多16MiB的UTF-8正文，不进行Unicode归一化。
// - password：宿主注入的1至1024字节UTF-8口令，不trim或记录日志。
// 返回：实际随机量、KDF及认证加密完成后的完整NC2；失败无部分密文，同步保留真实计算责任。
func EncryptModern(content, password string) (string, error) {
	return EncryptModernWithAAD(content, password, nil)
}

// EncryptModernWithAAD 业务作用：在UTF-8正文加密时绑定租户、记录或协议上下文，阻止跨上下文搬用密文。
// 参数说明：
// - content：最多16MiB的UTF-8正文。
// - password：宿主注入的1至1024字节UTF-8口令。
// - aad：最多64KiB的原业务上下文，不进入密文正文，调用期间不得并发改写。
// 返回：仅在完整NC2生成后返回；非法输入在熵与KDF前拒绝，不提供可取消的后台计算。
func EncryptModernWithAAD(content, password string, aad []byte) (string, error) {
	if err := validateModernPassword(password); err != nil {
		return "", err
	}
	if len(content) > ModernMaxPlaintextBytes || len(aad) > ModernMaxAADBytes {
		return "", ErrModernInputLimit
	}
	if !utf8.ValidString(content) {
		return "", ErrModernText
	}
	body := []byte(content)
	defer clearModernBytes(body)
	return EncryptModernBytesWithAAD(body, password, aad)
}

// EncryptModernBytes 业务作用：为任意二进制正文生成固定强度的NC2认证密文，不把二进制内容当作UTF-8。
// 参数说明：
// - content：最多16MiB的原字节，调用期间不得并发改写。
// - password：宿主注入的1至1024字节UTF-8口令。
// 返回：完整NC2或固定类别错误；不写NC1、不回退兼容AES入口，无后台任务或资源关闭权。
func EncryptModernBytes(content []byte, password string) (string, error) {
	return EncryptModernBytesWithAAD(content, password, nil)
}

// EncryptModernBytesWithAAD 业务作用：在所有输入门禁后冻结业务字节，以独立随机salt及nonce生成绑定原上下文的NC2。
// 参数说明：
// - content：最多16MiB的原字节，调用期间不得并发改写。
// - password：宿主注入的1至1024字节UTF-8口令。
// - aad：最多64KiB的原业务上下文，调用期间不得并发改写。
// 返回：熵、真实KDF与AEAD完整完成后返回token；熵失败不降级，错误不含秘密或外部错误正文。
func EncryptModernBytesWithAAD(content []byte, password string, aad []byte) (string, error) {
	if err := validateModernPassword(password); err != nil {
		return "", err
	}
	if len(content) > ModernMaxPlaintextBytes || len(aad) > ModernMaxAADBytes {
		return "", ErrModernInputLimit
	}
	// 在首次熵源调用前固定原正文与上下文，宿主提供的Reader不能在回调中替换本次业务输入。
	plaintext := bytes.Clone(content)
	defer clearModernBytes(plaintext)
	external := bytes.Clone(aad)
	defer clearModernBytes(external)
	reader := rand.Reader
	if reader == nil {
		return "", ErrModernEntropy
	}
	var salt [ModernSaltBytes]byte
	var nonce [ModernNonceBytes]byte
	// 两份随机量都必须完整取得；部分读取或任一次失败不能继续KDF，更不能复用零值或旧nonce。
	if _, err := io.ReadFull(reader, salt[:]); err != nil {
		return "", ErrModernEntropy
	}
	if _, err := io.ReadFull(reader, nonce[:]); err != nil {
		return "", ErrModernEntropy
	}
	return sealModern(plaintext, password, external, salt, nonce)
}

// sealModern 业务作用：将已固定的本轮业务输入和随机量按唯一写入协议完成密钥派生、认证与序列化。
// 参数说明：
// - content：已通过长度门禁并由本次调用持有的正文。
// - password：已通过口令门禁的原口令。
// - external：已冻结的原业务上下文。
// - salt：本轮从安全熵源完整取得的16字节随机盐。
// - nonce：本轮从安全熵源完整取得的12字节随机数。
// 返回：完整默认成本NC2，派生或算法不可用无部分密文；本包持有的派生密钥和临时AAD在退出时清零。
func sealModern(content []byte, password string, external []byte, salt [ModernSaltBytes]byte, nonce [ModernNonceBytes]byte) (string, error) {
	state := &modernEnvelopeState{
		format:     ModernFormatNC2,
		parameters: DefaultModernParameters(),
		salt:       salt,
		nonce:      nonce,
	}
	key, err := deriveModernKey(password, state)
	if err != nil {
		return "", err
	}
	defer clearModernBytes(key)
	authenticated, err := (&ModernEnvelope{state: state}).AssociatedData(external)
	if err != nil {
		return "", err
	}
	defer clearModernBytes(authenticated)
	aead, err := modernAEAD(key)
	if err != nil {
		return "", err
	}
	ciphertext := aead.Seal(nil, nonce[:], content, authenticated)
	return strings.Join([]string{
		ModernFormatNC2,
		strconv.FormatUint(uint64(state.parameters.MemoryKiB), 10),
		strconv.FormatUint(uint64(state.parameters.Iterations), 10),
		strconv.FormatUint(uint64(state.parameters.Parallelism), 10),
		base64.RawURLEncoding.EncodeToString(salt[:]),
		base64.RawURLEncoding.EncodeToString(nonce[:]),
		base64.RawURLEncoding.EncodeToString(ciphertext),
	}, "."), nil
}

// DecryptModern 业务作用：认证读取NC2或历史NC1，并在交付业务前验证明文UTF-8。
// 参数说明：
// - token：最多24MiB的完整自描述密文。
// - password：宿主注入的1至1024字节UTF-8原口令。
// 返回：仅在认证和文本验证都成功时返回完整正文，任何失败不交付部分文本。
func DecryptModern(token, password string) (string, error) {
	return DecryptModernWithAAD(token, password, nil)
}

// DecryptModernWithAAD 业务作用：按原上下文认证读取UTF-8正文，拒绝凭结构或错误上下文交付业务数据。
// 参数说明：
// - token：最多24MiB的完整自描述密文。
// - password：宿主注入的1至1024字节UTF-8原口令。
// - aad：加密时的原上下文，最多64KiB；NC1必须为空，调用期间不得并发改写。
// 返回：完整认证UTF-8正文；格式、成本、口令、AAD或UTF-8失败无部分交付，临时明文字节退出时清零。
func DecryptModernWithAAD(token, password string, aad []byte) (string, error) {
	body, err := DecryptModernBytesWithAAD(token, password, aad)
	if err != nil {
		return "", err
	}
	defer clearModernBytes(body)
	if !utf8.Valid(body) {
		return "", ErrModernText
	}
	return string(body), nil
}

// DecryptModernBytes 业务作用：只在完整AEAD认证成功后交付任意明文字节，NC1仅作为明确读取分支。
// 参数说明：
// - token：最多24MiB的完整NC2或NC1自描述密文。
// - password：宿主注入的1至1024字节UTF-8原口令。
// 返回：独立完整明文或固定错误，无旧AES降级、部分明文或后台计算。
func DecryptModernBytes(token, password string) ([]byte, error) {
	return DecryptModernBytesWithAAD(token, password, nil)
}

// DecryptModernBytesWithAAD 业务作用：先完成全部结构与预算门禁，再以原参数和上下文同步派生密钥并认证解密。
// 参数说明：
// - token：最多24MiB的完整自描述密文，不trim或宽容解码。
// - password：宿主注入的1至1024字节UTF-8原口令。
// - aad：最多64KiB的原上下文，NC1必须为空；调用期间不得并发改写。
// 返回：只有认证成功才交付独立完整明文；失败清零本次受控输出，无提前取消或虚假完成。
func DecryptModernBytesWithAAD(token, password string, aad []byte) ([]byte, error) {
	if err := validateModernPassword(password); err != nil {
		return nil, err
	}
	if len(aad) > ModernMaxAADBytes {
		return nil, ErrModernInputLimit
	}
	envelope, err := ParseModernToken(token)
	if err != nil {
		return nil, err
	}
	// NC1上下文能力及所有结构门禁必须在KDF前裁决，不能花费计算后忽略业务AAD。
	authenticated, err := envelope.AssociatedData(aad)
	if err != nil {
		return nil, err
	}
	defer clearModernBytes(authenticated)
	state := envelope.state
	key, err := deriveModernKey(password, state)
	if err != nil {
		return nil, err
	}
	defer clearModernBytes(key)
	aead, err := modernAEAD(key)
	if err != nil {
		return nil, err
	}
	output := make([]byte, len(state.ciphertext)-ModernTagBytes)
	plaintext, err := aead.Open(output[:0], state.nonce[:], state.ciphertext, authenticated)
	if err != nil {
		// AEAD实现可能在认证失败前触及目标空间，失败分支不得保留或交付候选明文。
		clearModernBytes(output)
		return nil, ErrModernAuthentication
	}
	return plaintext, nil
}

// validateModernPassword 业务作用：在熵与KDF前限定原口令的文本与容量，不以空白修整改变业务密钥。
// 参数说明：
// - password：宿主提供的原UTF-8口令。
// 返回：1至1024字节有效UTF-8时nil；否则固定拒绝，不执行密码学工作。
func validateModernPassword(password string) error {
	if len(password) == 0 || len(password) > ModernMaxPasswordBytes || !utf8.ValidString(password) {
		return ErrModernPassword
	}
	return nil
}

// deriveModernKey 业务作用：在再次限定原成本后执行真实NC2 Argon2id或只读NC1 PBKDF2，不降低算法强度。
// 参数说明：
// - password：原UTF-8口令。
// - state：由本包建立或完整解析的固定协议状态。
// 返回：完整32字节密钥，调用方承担清零责任；非法状态无KDF，实际计算返回前不释放执行责任。
func deriveModernKey(password string, state *modernEnvelopeState) ([]byte, error) {
	if err := validateModernPassword(password); err != nil {
		return nil, err
	}
	if state == nil {
		return nil, ErrModernToken
	}
	if state.format == ModernFormatNC1 {
		if state.parameters.Iterations < ModernMinPBKDF2Iterations || state.parameters.Iterations > ModernMaxPBKDF2Iterations {
			return nil, ErrModernParameters
		}
		key, err := pbkdf2.Key(sha256.New, password, state.salt[:], int(state.parameters.Iterations), 32)
		if err != nil {
			return nil, ErrModernCrypto
		}
		return key, nil
	}
	if state.format != ModernFormatNC2 || state.parameters.Validate() != nil {
		return nil, ErrModernParameters
	}
	secret := []byte(password)
	defer clearModernBytes(secret)
	return argon2.IDKey(secret, state.salt[:], state.parameters.Iterations, state.parameters.MemoryKiB, uint8(state.parameters.Parallelism), 32), nil
}

// modernAEAD 业务作用：仅为32字节现代派生密钥建立固定12字节nonce的AES-256-GCM，不选择兼容模式。
// 参数说明：
// - key：本轮真实KDF产生的32字节密钥。
// 返回：同步AEAD或固定算法不可用错误，不展开外部错误或保留公开密钥引用。
func modernAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, ErrModernCrypto
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrModernCrypto
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, ErrModernCrypto
	}
	return aead, nil
}

// clearModernBytes 业务作用：在本包的实际使用结束后清零受控临时字节，缩短可达秘密内容的保留期。
// 参数说明：
// - body：本包独立持有且不再交付业务的临时缓冲区，不得传入宿主输入或已交付输出。
// 返回：原缓冲区清零；不承诺Go运行时、第三方KDF工作区、AES密钥调度或宿主副本立即擦除与回收。
func clearModernBytes(body []byte) {
	clear(body)
	runtime.KeepAlive(body)
}
