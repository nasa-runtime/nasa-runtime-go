// RSA+AES 混合加密(对照 Rust hybrid.rs / Java CryptoTactics.RSA_AES)。
//
// 把 demo 里手写的"随机 AES key + RSA 加密 key + AES 加密数据"机制收敛成纯函数,供复用。
// 方向 = 服务端加密响应(对照 Java CryptoTactics.RSA_AES 的 ENCRYPT 分支):
//  1. AES key:调用方给非空 key 用之,空 → 随机 16B ASCII(对照 Java StringUtils.random(16));
//  2. aes = encryptRSAPrivate(key)(服务端私钥加密 AES key);
//  3. data = encryptAES(plaintext, key)(AES-ECB 加密明文)。
//
// 返回 (aes, data):aes 放进响应 BaseResponse.aes、data 放进 data。客户端用 RSA 公钥解 aes
// 得回 key、再 AES 解 data(见 RSAAESOpen)。
package ncrypto

// RSAAESSeal 业务作用：在显式兼容构建中封装既有协议的 AES 响应与公钥可恢复的密钥字段。
// 参数说明：
// - plaintext：按历史协议封装的正文。
// - rsaPrivateKeyB64：用于包装对称密钥的 Base64 PKCS8 私钥。
// - aesKey：宿主提供的原始对称密钥，空值生成 16 字节随机文本。
// 返回：历史 AES 密钥和密文两字段；默认构建在生成密钥和处理正文之前拒绝。
func RSAAESSeal(plaintext, rsaPrivateKeyB64, aesKey string) (aes string, data string, err error) {
	// 混合封装共用同一历史私钥权限，关闭时不能先生成对称密钥再失败。
	if !legacyRSAPrivateEnabled {
		return "", "", errLegacyRSAPrivateDisabled()
	}
	key := aesKey
	if key == "" {
		// 16B ASCII = 合法 AES-128 key(key 串 UTF-8 字节直接作 key)。
		key, err = RandomASCII(16)
		if err != nil {
			return "", "", err
		}
	}
	aes, err = EncryptRSAPrivate(key, rsaPrivateKeyB64)
	if err != nil {
		return "", "", err
	}
	data, err = EncryptAES(plaintext, key)
	if err != nil {
		return "", "", err
	}
	return aes, data, nil
}

// RSAAESOpen RSA+AES 混合解封(客户端解密响应方向;RSAAESSeal 的逆)。
// 用 RSA 公钥解出 AES key(DecryptRSAPublic(aes)),再 AES 解 data 得明文。
func RSAAESOpen(aes, data, rsaPublicKeyB64 string) (string, error) {
	key, err := DecryptRSAPublic(aes, rsaPublicKeyB64)
	if err != nil {
		return "", err
	}
	return DecryptAES(data, key)
}
