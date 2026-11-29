// RSA 非对称(对照 Rust rsa.rs / Java encryptRSA*/decryptRSA*/signRSA/verifyRSA/OAEP/generateRSAKeyPair)。
//
// 字节保真:
//   - "RSA" = PKCS1 v1.5(非 OAEP);自动分段(encrypt 块=keyLen-11、decrypt 块=keyLen,顺序拼接)。
//   - 公钥 = Base64(X509 SPKI)、私钥 = Base64(PKCS8 DER)。
//   - 私钥加密 = PKCS1 type-1:Go 无此高层 API,用 math/big raw 模幂 + 手工 `00 01 FF.. 00` padding;
//     公钥解密 = type-1 unpad(同样低层)。两者是 Java encryptRSAPrivate/decryptRSAPublic 的对等物。
//   - 签名 = SHA256withRSA(PKCS1 v1.5);OAEP = SHA-256 + MGF1。
package ncrypto

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"math/big"
)

// ---------- 密钥解析(Base64 DER) ----------

func parsePublic(b64 string) (*rsa.PublicKey, error) {
	der, err := b64Decode(b64)
	if err != nil {
		return nil, errConfig("RSA 公钥 base64: %v", err)
	}
	pub, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil, errConfig("RSA 公钥 SPKI 解析失败: %v", err)
	}
	k, ok := pub.(*rsa.PublicKey)
	if !ok {
		return nil, errConfig("RSA 公钥不是 RSA 类型")
	}
	return k, nil
}

func parsePrivate(b64 string) (*rsa.PrivateKey, error) {
	der, err := b64Decode(b64)
	if err != nil {
		return nil, errConfig("RSA 私钥 base64: %v", err)
	}
	key, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, errConfig("RSA 私钥 PKCS8 解析失败: %v", err)
	}
	k, ok := key.(*rsa.PrivateKey)
	if !ok {
		return nil, errConfig("RSA 私钥不是 RSA 类型")
	}
	return k, nil
}

// ValidateRSAPrivateKey 检查历史服务使用的 RSA 私钥材料。
//
// 业务作用：在装配安全边界时核对私钥的编码、算法和最低模数长度，避免接收请求后才发现配置不可用。
// 参数说明:
//   - privateKeyB64：标准 Base64 编码的 PKCS8 私钥。
//
// 返回：成功时返回模数位数；编码、算法或模数不符合约定时返回固定配置错误。此步骤不执行私钥运算。
func ValidateRSAPrivateKey(privateKeyB64 string) (int, error) {
	key, err := parsePrivate(privateKeyB64)
	if err != nil || key.N.BitLen() < 1024 {
		return 0, errConfig("RSA 私钥必须是有效的 PKCS8 且模数至少 1024 位")
	}
	return key.N.BitLen(), nil
}

// LegacyRSAPrivateOperationsEnabled 报告当前构建是否允许显式旧 RSA 私钥运算。
//
// 业务作用：供路由或迁移进程在就绪前复验编译权限。
// 参数说明: 无。
// 返回：仅启用 legacy_rsa_private 构建标记时返回 true。
func LegacyRSAPrivateOperationsEnabled() bool {
	return legacyRSAPrivateEnabled
}

// blocksOf 按块大小切分;空输入也产 1 个(空)块 —— 对齐 Java rsaDoFinal 对空输入仍 doFinal(empty) 产 1 块
// (否则空 payload 跨语言不一致:Go 输出空串、Java 输出 1 块)。
func blocksOf(data []byte, block int) [][]byte {
	if len(data) == 0 {
		return [][]byte{{}}
	}
	var out [][]byte
	for i := 0; i < len(data); i += block {
		end := i + block
		if end > len(data) {
			end = len(data)
		}
		out = append(out, data[i:end])
	}
	return out
}

// leftPad 左补零到 len 字节(big.Int 的 big-endian 可能短于模数字节数)。
func leftPad(b []byte, length int) []byte {
	if len(b) >= length {
		return b
	}
	out := make([]byte, length)
	copy(out[length-len(b):], b)
	return out
}

// rsaCiphertextGuard RSA 密文合法性守卫 —— 空密文 / 非完整 block 是非法密文(Java cipher.doFinal 会抛),
// 不应解成空明文/截断。两个解密方向共用。
func rsaCiphertextGuard(ct []byte, blockSize int) error {
	if len(ct) == 0 {
		return errDecrypt("RSA 密文不能为空")
	}
	if len(ct)%blockSize != 0 {
		return errDecrypt("RSA 密文长度非法: %d 不是 block size %d 的整数倍", len(ct), blockSize)
	}
	return nil
}

// ==================== 标准方向:公钥加密 / 私钥解密(PKCS1 v1.5 type-2) ====================

// EncryptRSAPublic RSA 公钥加密(字符串输入,Base64 输出,自动分段)。对照 Java encryptRSAPublic。
func EncryptRSAPublic(content, publicKeyB64 string) (string, error) {
	key, err := parsePublic(publicKeyB64)
	if err != nil {
		return "", err
	}
	k := key.Size()
	block := k - 11 // PKCS1 v1.5 type-2 最大明文 = keyLen-11
	if block < 1 {
		return "", errConfig("RSA 模数过小")
	}
	var out []byte
	for _, chunk := range blocksOf([]byte(content), block) {
		c, e := rsa.EncryptPKCS1v15(rand.Reader, key, chunk)
		if e != nil {
			return "", errEncrypt("RSA 公钥加密: %v", e)
		}
		out = append(out, c...)
	}
	return b64Encode(out), nil
}

// DecryptRSAPrivate 业务作用：仅在显式兼容构建中读取 PKCS#1 v1.5 的历史分段密文。
// 参数说明：
// - cipherB64：原 Base64 分段密文。
// - privateKeyB64：经过授权的 PKCS8 私钥。
// 返回：启用时返回完整 UTF-8 明文。默认构建在读取密钥和密文前返回配置错误。
func DecryptRSAPrivate(cipherB64, privateKeyB64 string) (string, error) {
	// 默认构建禁止这一类私钥运算进入解析和填充裁决，保留受控迁移的显式边界。
	if !legacyRSAPrivateEnabled {
		return "", errLegacyRSAPrivateDisabled()
	}
	key, err := parsePrivate(privateKeyB64)
	if err != nil {
		return "", err
	}
	k := key.Size()
	ct, err := b64Decode(cipherB64)
	if err != nil {
		return "", errDecrypt("RSA 密文 base64: %v", err)
	}
	if err := rsaCiphertextGuard(ct, k); err != nil {
		return "", err
	}
	var out []byte
	for i := 0; i < len(ct); i += k {
		pt, e := rsa.DecryptPKCS1v15(rand.Reader, key, ct[i:i+k])
		if e != nil {
			return "", errDecrypt("RSA 私钥解密: %v", e)
		}
		out = append(out, pt...)
	}
	return decryptedString(out)
}

// ==================== 私钥加密 / 公钥解密(PKCS1 type-1,低层 raw RSA) ====================

// privateEncryptBlock 单块 PKCS1 type-1 私钥加密:c = (00 01 FF.. 00 ‖ data)^d mod n,输出 k 字节。
func privateEncryptBlock(key *rsa.PrivateKey, data []byte, k int) ([]byte, error) {
	// type-1 padding 至少 8 个 0xFF,故 data.len() <= k-11。
	if len(data) > k-11 {
		return nil, errEncrypt("RSA type-1 单块数据过长")
	}
	em := make([]byte, k)
	em[0] = 0x00
	em[1] = 0x01
	psEnd := k - len(data) - 1 // [2, psEnd) 填 0xFF,em[psEnd]=0x00
	for i := 2; i < psEnd; i++ {
		em[i] = 0xFF
	}
	em[psEnd] = 0x00
	copy(em[psEnd+1:], data)
	// c = em^d mod n —— Go 无私钥加密 API,用 math/big 手写裸模幂。
	m := new(big.Int).SetBytes(em)
	c := new(big.Int).Exp(m, key.D, key.N)
	return leftPad(c.Bytes(), k), nil
}

// publicDecryptBlock 单块 type-1 公钥解密:m = c^e mod n,去 `00 01 FF.. 00` padding。
func publicDecryptBlock(key *rsa.PublicKey, block []byte, k int) ([]byte, error) {
	c := new(big.Int).SetBytes(block)
	m := new(big.Int).Exp(c, big.NewInt(int64(key.E)), key.N)
	em := leftPad(m.Bytes(), k)
	if len(em) < 11 || em[0] != 0x00 || em[1] != 0x01 {
		return nil, errDecrypt("RSA type-1 padding 头非法")
	}
	i := 2
	for i < len(em) && em[i] == 0xFF {
		i++
	}
	// 至少 8 个 0xFF(i>=10),再接 0x00。
	if i >= len(em) || em[i] != 0x00 || i < 10 {
		return nil, errDecrypt("RSA type-1 padding 分隔符非法")
	}
	out := make([]byte, len(em)-(i+1))
	copy(out, em[i+1:])
	return out, nil
}

// EncryptRSAPrivate 业务作用：仅在显式兼容构建中产生历史 PKCS#1 type-1 分段数据。
// 参数说明：
// - content：沿既有公开互通合同封装的正文。
// - privateKeyB64：宿主交付的 PKCS8 私钥。
// 返回：启用时返回公钥可读的 Base64 封装；默认构建返回配置错误。
func EncryptRSAPrivate(content, privateKeyB64 string) (string, error) {
	// 私钥兼容权限来自编译配置，业务正文或运行时参数无法提升该权限。
	if !legacyRSAPrivateEnabled {
		return "", errLegacyRSAPrivateDisabled()
	}
	key, err := parsePrivate(privateKeyB64)
	if err != nil {
		return "", err
	}
	k := key.Size()
	block := k - 11
	if block < 1 {
		return "", errConfig("RSA 模数过小")
	}
	var out []byte
	for _, chunk := range blocksOf([]byte(content), block) {
		b, e := privateEncryptBlock(key, chunk, k)
		if e != nil {
			return "", e
		}
		out = append(out, b...)
	}
	return b64Encode(out), nil
}

// errLegacyRSAPrivateDisabled 业务作用：为未授予历史 RSA 私钥权限的构建返回统一配置结果。
// 参数说明: 无。
// 返回：新的 KindConfig 错误，告知宿主显式构建开关。
func errLegacyRSAPrivateDisabled() *CryptoError {
	return errConfig("legacy RSA private operation requires build tag legacy_rsa_private")
}

// DecryptRSAPublic RSA 公钥解密(Base64 密文输入,UTF-8 输出,自动分段;type-1 unpad)。对照 Java decryptRSAPublic。
func DecryptRSAPublic(cipherB64, publicKeyB64 string) (string, error) {
	key, err := parsePublic(publicKeyB64)
	if err != nil {
		return "", err
	}
	k := key.Size()
	ct, err := b64Decode(cipherB64)
	if err != nil {
		return "", errDecrypt("RSA 密文 base64: %v", err)
	}
	if err := rsaCiphertextGuard(ct, k); err != nil {
		return "", err
	}
	var out []byte
	for i := 0; i < len(ct); i += k {
		pt, e := publicDecryptBlock(key, ct[i:i+k], k)
		if e != nil {
			return "", e
		}
		out = append(out, pt...)
	}
	return decryptedString(out)
}

// ==================== 签名 / 验签(SHA256withRSA = PKCS1 v1.5) ====================

// SignRSA RSA 私钥签名(SHA256withRSA,Base64 输出)。对照 Java signRSA。
func SignRSA(content, privateKeyB64 string) (string, error) {
	key, err := parsePrivate(privateKeyB64)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte(content))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		return "", errEncrypt("RSA 签名: %v", err)
	}
	return b64Encode(sig), nil
}

// VerifyRSA RSA 公钥验签(SHA256withRSA)。出错即 false。对照 Java verifyRSA。
func VerifyRSA(content, signB64, publicKeyB64 string) bool {
	key, err := parsePublic(publicKeyB64)
	if err != nil {
		return false
	}
	sig, err := b64Decode(signB64)
	if err != nil {
		return false
	}
	digest := sha256.Sum256([]byte(content))
	return rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], sig) == nil
}

// ==================== RSA-OAEP(SHA-256 / MGF1) ====================

// EncryptRSAOAEP RSA-OAEP 公钥加密(RSA/ECB/OAEPWithSHA-256AndMGF1Padding)。对照 Java encryptRSAOAEP。
func EncryptRSAOAEP(content, publicKeyB64 string) (string, error) {
	key, err := parsePublic(publicKeyB64)
	if err != nil {
		return "", err
	}
	ct, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, key, []byte(content), nil)
	if err != nil {
		return "", errEncrypt("RSA-OAEP 加密: %v", err)
	}
	return b64Encode(ct), nil
}

// DecryptRSAOAEP RSA-OAEP 私钥解密。对照 Java decryptRSAOAEP。
func DecryptRSAOAEP(cipherB64, privateKeyB64 string) (string, error) {
	key, err := parsePrivate(privateKeyB64)
	if err != nil {
		return "", err
	}
	ct, err := b64Decode(cipherB64)
	if err != nil {
		return "", errDecrypt("OAEP 密文 base64: %v", err)
	}
	pt, err := rsa.DecryptOAEP(sha256.New(), rand.Reader, key, ct, nil)
	if err != nil {
		return "", errDecrypt("RSA-OAEP 解密: %v", err)
	}
	return decryptedString(pt)
}

// ==================== 密钥对生成 ====================

// GenerateRSAKeyPair 生成 RSA 公私钥对,返回 (私钥 Base64(PKCS8), 公钥 Base64(SPKI))。bits >= 2048。
func GenerateRSAKeyPair(bits int) (priv string, pub string, err error) {
	if bits < 2048 {
		return "", "", errConfig("RSA keysize 不能小于 2048,当前: %d", bits)
	}
	key, e := rsa.GenerateKey(rand.Reader, bits)
	if e != nil {
		return "", "", errEncrypt("RSA 生成: %v", e)
	}
	privDER, e := x509.MarshalPKCS8PrivateKey(key)
	if e != nil {
		return "", "", errEncrypt("私钥编码: %v", e)
	}
	pubDER, e := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if e != nil {
		return "", "", errEncrypt("公钥编码: %v", e)
	}
	return b64Encode(privDER), b64Encode(pubDER), nil
}
