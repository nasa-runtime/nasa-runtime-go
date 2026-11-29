package naweb

import (
	"sync/atomic"
	"time"

	"nasa/ncrypto"
)

// LegacyRSAAlgorithm 选择显式支持的两种历史 RSA 请求与响应合同。
type LegacyRSAAlgorithm uint8

const (
	// LegacyRSA 以历史分段 RSA PKCS#1 v1.5 处理 data。
	LegacyRSA LegacyRSAAlgorithm = iota + 1
	// LegacyRSAAES 用 RSA 包装会话密钥，并用 AES 处理 data。
	LegacyRSAAES
)

// LegacyRSAKeyConfig 配置历史 RSA 私钥的算法、时限、使用次数与独立运行时授权。
type LegacyRSAKeyConfig struct {
	Algorithm              LegacyRSAAlgorithm
	AllowPrivateOperations bool
	NotBefore              time.Time
	Expires                time.Time
	MaxInvocations         uint64
}

// LegacyRSAKey 持有经过双门审核的旧 RSA 密钥与调用额度。
type LegacyRSAKey struct {
	state *legacyCryptoKeyState
}

// NewLegacyRSAKey 在显式迁移流程中构造旧 RSA 密钥句柄。
//
// 业务作用：在读取私钥格式前核对构建权限及调用方的独立授权。
// 参数说明:
//   - material：标准 Base64 的原 PKCS8 RSA 私钥文本。
//   - config：算法、私钥授权、使用期限及调用预算。
//
// 返回：两项授权同在且密钥配置有效时返回原句柄；失败时返回固定配置错误，不执行私钥运算。
func NewLegacyRSAKey(material []byte, config LegacyRSAKeyConfig) (*LegacyRSAKey, error) {
	// 默认构建或运行期未授权时，在读取和验证敏感材料之前停止。
	if !config.AllowPrivateOperations || !ncrypto.LegacyRSAPrivateOperationsEnabled() {
		return nil, ErrLegacyCryptoConfig
	}
	var algorithm legacyCryptoAlgorithm
	switch config.Algorithm {
	case LegacyRSA:
		algorithm = legacyCryptoRSA
	case LegacyRSAAES:
		algorithm = legacyCryptoRSAAES
	default:
		return nil, ErrLegacyCryptoConfig
	}
	if len(material) == 0 || len(material) > 64<<10 || config.MaxInvocations == 0 ||
		(!config.NotBefore.IsZero() && !config.Expires.IsZero() && !config.NotBefore.Before(config.Expires)) {
		return nil, ErrLegacyCryptoConfig
	}
	encoded := string(material)
	// 拒绝同一材料的换行或非规范编码，避免用等价文本重复装配同一密钥额度。
	if !isLegacyCiphertextBase64(encoded) {
		return nil, ErrLegacyCryptoConfig
	}
	if _, err := ncrypto.ValidateRSAPrivateKey(encoded); err != nil {
		return nil, ErrLegacyCryptoConfig
	}
	return &LegacyRSAKey{
		state: &legacyCryptoKeyState{
			algorithm:      algorithm,
			material:       encoded,
			notBefore:      config.NotBefore,
			expires:        config.Expires,
			maxInvocations: config.MaxInvocations,
			used:           new(atomic.Uint64),
		},
	}, nil
}

// NewLegacyRSAProtocol 冻结旧 RSA 或 RSA_AES 的无 kid 线协议。
//
// 业务作用：为显式历史互通设定一个当前和至多一个同算法的历史候选。
// 参数说明:
//   - active：按本构建和运行时权限审核的当前 RSA 私钥。
//   - previous：可选的历史私钥句柄。
//   - limits：信封和业务正文的单次限制。
//
// 返回：有效时返回协议，缺失或重复候选、算法不匹配或限额无效时返回配置错误。
func NewLegacyRSAProtocol(active, previous *LegacyRSAKey, limits LegacyCryptoLimits) (*LegacyCryptoProtocol, error) {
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

// decrypt 使用本次已经获得一次操作资格的原密钥解开信封。
//
// 业务作用：按配置固定算法处理 data，只有混合模式才解释包装字段。
// 参数说明:
//   - ciphertext：已经过外层限制的 data 密文。
//   - auxiliary：RSA_AES 信封的密钥包装，其余算法为空。
//
// 返回：成功返回原 UTF-8 业务正文；失败时调用方只对外交付固定错误。
func (key *legacyCryptoKeyState) decrypt(ciphertext, auxiliary string) (string, error) {
	switch key.algorithm {
	case legacyCryptoAES:
		return ncrypto.DecryptAES(ciphertext, key.material)
	case legacyCryptoRSA:
		return ncrypto.DecryptRSAPrivate(ciphertext, key.material)
	case legacyCryptoRSAAES:
		sessionKey, err := ncrypto.DecryptRSAPrivate(auxiliary, key.material)
		if err != nil {
			return "", ErrLegacyCryptoWire
		}
		return ncrypto.DecryptAES(ciphertext, sessionKey)
	default:
		return "", ErrLegacyCryptoConfig
	}
}

// encrypt 使用本次已经获得一次操作资格的原密钥封装业务 data。
//
// 业务作用：沿用本次交换已固定的算法，混合模式使用新生成的会话密钥。
// 参数说明:
//   - plaintext：业务响应 data 的完整序列化文本。
//
// 返回：成功返回 data 密文和可选的 aes 包装；任何失败均不能使用原明文作为后备。
func (key *legacyCryptoKeyState) encrypt(plaintext string) (string, string, error) {
	switch key.algorithm {
	case legacyCryptoAES:
		data, err := ncrypto.EncryptAES(plaintext, key.material)
		return data, "", err
	case legacyCryptoRSA:
		data, err := ncrypto.EncryptRSAPrivate(plaintext, key.material)
		return data, "", err
	case legacyCryptoRSAAES:
		wrapped, data, err := ncrypto.RSAAESSeal(plaintext, key.material, "")
		return data, wrapped, err
	default:
		return "", "", ErrLegacyCryptoConfig
	}
}
