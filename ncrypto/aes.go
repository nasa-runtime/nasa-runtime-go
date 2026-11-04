// AES 对称加密(对照 Rust aes.rs / Java encryptAES*/decryptAES*)。ECB / CBC / GCM。
//
// 字节保真:
//   - AES key = key 字符串的 UTF-8 字节,不解码;长度必须 16/24/32(决定 AES-128/192/256)。
//   - ECB/CBC 用 PKCS5Padding(= PKCS7,16 字节块)。
//   - CBC 默认变体 IV = key 字节;独立 IV 变体 IV = iv 串 UTF-8 字节。
//   - GCM 布局 = Base64(IV[12] ‖ ciphertext ‖ tag[16]),IV 随机(crypto/rand);tag 128 bit。
//   - HEX 输出/输入用大写 hex(对照 Java toHex)。
package ncrypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"unicode/utf8"
)

const aesBlockSize = 16 // AES 块大小固定 16 字节
const gcmIVLen = 12     // GCM nonce 长度,与 Rust GCM_IV_LEN 一致

// decryptedString 把解密明文转字符串并校验 UTF-8：非法 UTF-8 即返回 errDecrypt。
// 对齐 Rust 所有解密出口的 String::from_utf8(pt).map_err(|_| decrypt 错误)——Go 的 string([]byte)
// 不校验、会原样保留非法字节，故此处显式校验以保持跨语言一致（ECB/CBC/RSA-PKCS1 无认证，错 key
// 可能 unpad 成功却得乱码字节；GCM/OAEP 有认证一般不触发，但统一校验与 Rust 各出口一致）。
func decryptedString(pt []byte) (string, error) {
	if !utf8.Valid(pt) {
		return "", errDecrypt("解密明文非合法 UTF-8")
	}
	return unsafeString(pt), nil
}

// newAESCipher 用 key 字符串的 UTF-8 字节构造 AES block cipher。
// 注意:key 不做任何解码,直接当字节用,故长度必须 16/24/32。
func newAESCipher(key []byte) (cipher.Block, error) {
	switch len(key) {
	case 16, 24, 32:
		b, err := aes.NewCipher(key)
		if err != nil {
			return nil, errConfig("AES key 非法: %v", err)
		}
		return b, nil
	default:
		return nil, errConfig("AES key 必须 16/24/32 字节,实际 %d", len(key))
	}
}

// ---------- PKCS7 padding(= Java PKCS5Padding,16 字节块) ----------

// pkcs7Pad 手写 PKCS7 填充:补 n 个值为 n 的字节(n ∈ [1,16],满块也补一整块)。
func pkcs7Pad(data []byte) []byte {
	n := aesBlockSize - len(data)%aesBlockSize
	out := make([]byte, len(data)+n)
	copy(out, data)
	for i := len(data); i < len(out); i++ {
		out[i] = byte(n)
	}
	return out
}

// pkcs7Unpad 手写 PKCS7 去填充,校验填充合法性(对照 Rust Pkcs7 解码会校验)。
func pkcs7Unpad(data []byte) ([]byte, error) {
	if len(data) == 0 || len(data)%aesBlockSize != 0 {
		return nil, errDecrypt("PKCS7 数据长度非法")
	}
	n := int(data[len(data)-1])
	if n == 0 || n > aesBlockSize || n > len(data) {
		return nil, errDecrypt("PKCS7 padding 非法")
	}
	for i := len(data) - n; i < len(data); i++ {
		if data[i] != byte(n) {
			return nil, errDecrypt("PKCS7 padding 字节不一致")
		}
	}
	return data[:len(data)-n], nil
}

// ---------- ECB(Go 标准库无 ECB mode,手写 16 字节块循环) ----------

func ecbEncrypt(key, data []byte) ([]byte, error) {
	block, err := newAESCipher(key)
	if err != nil {
		// ECB 加密失败语义上属 encrypt,但 key 长度问题已在 newAESCipher 标为 config;此处保留其错误类别。
		return nil, err
	}
	padded := pkcs7Pad(data)
	// ECB = 每个 16 字节块独立 Encrypt(无 IV、无链)。支持原地加密。
	for i := 0; i < len(padded); i += aesBlockSize {
		block.Encrypt(padded[i:i+aesBlockSize], padded[i:i+aesBlockSize])
	}
	return padded, nil
}

func ecbDecrypt(key, ct []byte) ([]byte, error) {
	block, err := newAESCipher(key)
	if err != nil {
		return nil, err
	}
	if len(ct) == 0 || len(ct)%aesBlockSize != 0 {
		return nil, errDecrypt("AES-ECB 密文长度非法")
	}
	// 支持原地解密。
	for i := 0; i < len(ct); i += aesBlockSize {
		block.Decrypt(ct[i:i+aesBlockSize], ct[i:i+aesBlockSize])
	}
	return pkcs7Unpad(ct)
}

// ---------- CBC ----------

func cbcEncrypt(key, iv, data []byte) ([]byte, error) {
	block, err := newAESCipher(key)
	if err != nil {
		return nil, err
	}
	if len(iv) != aesBlockSize {
		return nil, errEncrypt("AES-CBC IV 必须 16 字节,实际 %d", len(iv))
	}
	padded := pkcs7Pad(data)
	// 支持原地加密。
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(padded, padded)
	return padded, nil
}

func cbcDecrypt(key, iv, ct []byte) ([]byte, error) {
	block, err := newAESCipher(key)
	if err != nil {
		return nil, err
	}
	if len(iv) != aesBlockSize {
		return nil, errDecrypt("AES-CBC IV 必须 16 字节,实际 %d", len(iv))
	}
	if len(ct) == 0 || len(ct)%aesBlockSize != 0 {
		return nil, errDecrypt("AES-CBC 密文长度非法")
	}
	// 支持原地解密。
	cipher.NewCBCDecrypter(block, iv).CryptBlocks(ct, ct)
	return pkcs7Unpad(ct)
}

func encodeOut(b []byte, enc EncOutput) string {
	if enc == EncHex {
		return hexUpper(b) // 对照 Java toHex 大写
	}
	return b64Encode(b)
}

func decodeIn(s string, enc EncOutput) ([]byte, error) {
	if enc == EncHex {
		return hexDecode(s)
	}
	return b64Decode(s)
}

// ==================== AES-ECB(默认 encryptAES) ====================

// EncryptAES AES-ECB 加密(PKCS5,Base64 输出)。对照 Java encryptAES(content,key)。
func EncryptAES(content, key string) (string, error) {
	ct, err := ecbEncrypt(unsafeBytes(key), unsafeBytes(content))
	if err != nil {
		return "", err
	}
	return encodeOut(ct, EncBase64), nil
}

// DecryptAES AES-ECB 解密(PKCS5,Base64 输入)。
func DecryptAES(cipherText, key string) (string, error) {
	raw, err := b64Decode(cipherText)
	if err != nil {
		return "", err
	}
	pt, err := ecbDecrypt(unsafeBytes(key), raw)
	if err != nil {
		return "", err
	}
	return decryptedString(pt)
}

// EncryptAESHex AES-ECB 加密(PKCS5,大写 HEX 输出)。对照 Java encryptAESHex。
func EncryptAESHex(content, key string) (string, error) {
	ct, err := ecbEncrypt(unsafeBytes(key), unsafeBytes(content))
	if err != nil {
		return "", err
	}
	return encodeOut(ct, EncHex), nil
}

// DecryptAESHex AES-ECB 解密(PKCS5,HEX 输入,大小写均可)。
func DecryptAESHex(cipherText, key string) (string, error) {
	raw, err := hexDecode(cipherText)
	if err != nil {
		return "", err
	}
	pt, err := ecbDecrypt(unsafeBytes(key), raw)
	if err != nil {
		return "", err
	}
	return decryptedString(pt)
}

// ==================== AES-CBC ====================

// EncryptAESCBC AES-CBC 加密(PKCS5,IV = key 字节,Base64 输出)。对照 Java encryptAESCBC(content,key)。
// IV = key 是弱实践,仅为互通保真照搬。
func EncryptAESCBC(content, key string) (string, error) {
	ct, err := cbcEncrypt(unsafeBytes(key), unsafeBytes(key), unsafeBytes(content))
	if err != nil {
		return "", err
	}
	return b64Encode(ct), nil
}

// EncryptAESCBCIV AES-CBC 加密(PKCS5,独立 IV = iv 串 UTF-8 字节,Base64 输出)。
func EncryptAESCBCIV(content, key, iv string) (string, error) {
	ct, err := cbcEncrypt(unsafeBytes(key), unsafeBytes(iv), unsafeBytes(content))
	if err != nil {
		return "", err
	}
	return b64Encode(ct), nil
}

// DecryptAESCBC AES-CBC 解密(PKCS5,IV = key 字节,Base64 输入)。
func DecryptAESCBC(cipherText, key string) (string, error) {
	raw, err := b64Decode(cipherText)
	if err != nil {
		return "", err
	}
	pt, err := cbcDecrypt(unsafeBytes(key), unsafeBytes(key), raw)
	if err != nil {
		return "", err
	}
	return decryptedString(pt)
}

// DecryptAESCBCIV AES-CBC 解密(PKCS5,独立 IV,Base64 输入)。
func DecryptAESCBCIV(cipherText, key, iv string) (string, error) {
	raw, err := b64Decode(cipherText)
	if err != nil {
		return "", err
	}
	pt, err := cbcDecrypt(unsafeBytes(key), unsafeBytes(iv), raw)
	if err != nil {
		return "", err
	}
	return decryptedString(pt)
}

// ==================== AES-GCM(认证加密,推荐新用途) ====================

// EncryptAESGCM AES-GCM 加密。输出 Base64(IV[12] ‖ ciphertext ‖ tag[16]),IV 随机(crypto/rand)。
// 对照 Java encryptAESGCM。
//
// 布局说明:Go gcm.Seal 返回 ciphertext‖tag 拼接,我们在前面再拼 12 字节 nonce,
// 得到 IV‖ct‖tag —— 与 Java/Rust 完全一致,解密时从头部切 12 字节做 nonce。
func EncryptAESGCM(content, key string) (string, error) {
	block, err := newAESCipher(unsafeBytes(key))
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block) // 默认 nonce 12 字节、tag 128 bit
	if err != nil {
		return "", errEncrypt("AES-GCM 初始化: %v", err)
	}
	// 一次性分配包含 nonce + ciphertext + tag 的缓冲区容量，避免 Seal 重分配
	nonce := make([]byte, gcmIVLen, gcmIVLen+len(content)+gcm.Overhead())
	if _, err := rand.Read(nonce); err != nil {
		return "", errEncrypt("AES-GCM nonce: %v", err)
	}
	// Seal(dst=nonce, nonce, plaintext, nil):dst 预置 nonce,返回 nonce‖ct‖tag。
	out := gcm.Seal(nonce, nonce, unsafeBytes(content), nil)
	return b64Encode(out), nil
}

// DecryptAESGCM AES-GCM 解密(从密文头部取 IV)。对照 Java decryptAESGCM。
func DecryptAESGCM(cipherText, key string) (string, error) {
	block, err := newAESCipher(unsafeBytes(key))
	if err != nil {
		return "", err
	}
	decoded, err := b64Decode(cipherText)
	if err != nil {
		return "", err
	}
	if len(decoded) < gcmIVLen {
		return "", errDecrypt("AES-GCM 密文过短(无 IV)")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", errConfig("AES-GCM 初始化: %v", err)
	}
	nonce := decoded[:gcmIVLen] // 头部 12 字节是 IV
	ct := decoded[gcmIVLen:]    // 其余 = ct‖tag,局部支持原地解密
	pt, err := gcm.Open(ct[:0], nonce, ct, nil)
	if err != nil {
		return "", errDecrypt("AES-GCM 认证/解密失败: %v", err)
	}
	return decryptedString(pt)
}

// ==================== 通用(自定义 mode + 编码) ====================

// EncryptAESWith AES 加密(自定义 ECB/CBC + Base64/HEX 输出)。对照 Java 通用 encryptAES(c,key,transformation,mode)。
// CBC 模式 IV = key 字节(默认变体)。
func EncryptAESWith(content, key string, mode AesMode, enc EncOutput) (string, error) {
	var ct []byte
	var err error
	switch mode {
	case AesEcbPkcs5:
		ct, err = ecbEncrypt(unsafeBytes(key), unsafeBytes(content))
	case AesCbcPkcs5:
		ct, err = cbcEncrypt(unsafeBytes(key), unsafeBytes(key), unsafeBytes(content))
	default:
		return "", errConfig("未知 AES mode")
	}
	if err != nil {
		return "", err
	}
	return encodeOut(ct, enc), nil
}

// DecryptAESWith AES 解密(自定义 ECB/CBC + Base64/HEX 输入)。
func DecryptAESWith(cipherText, key string, mode AesMode, enc EncOutput) (string, error) {
	raw, err := decodeIn(cipherText, enc)
	if err != nil {
		return "", err
	}
	var pt []byte
	switch mode {
	case AesEcbPkcs5:
		pt, err = ecbDecrypt(unsafeBytes(key), raw)
	case AesCbcPkcs5:
		pt, err = cbcDecrypt(unsafeBytes(key), unsafeBytes(key), raw)
	default:
		return "", errConfig("未知 AES mode")
	}
	if err != nil {
		return "", err
	}
	return decryptedString(pt)
}
