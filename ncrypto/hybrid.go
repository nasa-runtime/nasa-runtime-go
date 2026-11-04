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

// RSAAESSeal RSA+AES 混合封装(服务端加密响应方向;对照 Java CryptoTactics.RSA_AES ENCRYPT)。
//
//   - plaintext:待加密明文。
//   - rsaPrivateKeyB64:服务端 RSA 私钥(Base64 DER);用于加密 AES key。
//   - aesKey:非空字符串用指定 16B key;空字符串 → 随机 16B ASCII。
//
// 返回 (aes, data):aes = EncryptRSAPrivate(key) base64,data = EncryptAES(plaintext, key) base64。
//
// 说明:Rust 用 Option<&str> 区分"指定 / 不指定";Go 无 Option,用空字符串表示"不指定"
// (16B ASCII key 永不为空,故空串作哨兵安全;需要显式空 key 的场景本不存在,因 key 必须 16/24/32 字节)。
func RSAAESSeal(plaintext, rsaPrivateKeyB64, aesKey string) (aes string, data string, err error) {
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
