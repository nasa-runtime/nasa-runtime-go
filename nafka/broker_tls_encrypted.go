package nafka

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"hash"
)

var (
	kafkaPBES2  = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 5, 13}
	kafkaPBKDF2 = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 5, 12}
	kafkaAES128 = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 1, 2}
	kafkaAES192 = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 1, 22}
	kafkaAES256 = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 1, 42}
	kafkaSHA1   = asn1.ObjectIdentifier{1, 2, 840, 113549, 2, 7}
	kafkaSHA224 = asn1.ObjectIdentifier{1, 2, 840, 113549, 2, 8}
	kafkaSHA256 = asn1.ObjectIdentifier{1, 2, 840, 113549, 2, 9}
	kafkaSHA384 = asn1.ObjectIdentifier{1, 2, 840, 113549, 2, 10}
	kafkaSHA512 = asn1.ObjectIdentifier{1, 2, 840, 113549, 2, 11}
)

// unlockKafkaTLSIdentity 业务作用：将一个明确加密的 broker 私钥交给既有证书配对门禁，临时解密数据只在构造期存留。
// 参数说明：
// - material：同时声明证书链和唯一加密私钥的有界 PEM。
// - password：用于此密钥的非空密码，构造不取得调用方密码切片的所有权。
// 返回：独立的临时无密码 PEM，调用方应在构造后清除。结构、格式或解密失败均返回固定错误。
func unlockKafkaTLSIdentity(material, password []byte) ([]byte, error) {
	if len(material) == 0 || len(material) > maxKafkaTLSMaterial || len(password) == 0 || len(password) > 4096 {
		return nil, ErrConfig
	}
	var encrypted, before, after []byte
	certificates := 0
	material = bytes.TrimSpace(material)
	for pending := material; len(pending) != 0; {
		block, rest := decodeKafkaTLSBlock(pending)
		if block == nil {
			return nil, ErrConfig
		}
		switch block.Type {
		case "CERTIFICATE":
			certificates++
			if certificates > 16 {
				return nil, ErrConfig
			}
		case "ENCRYPTED PRIVATE KEY":
			if encrypted != nil || len(block.Bytes) == 0 {
				return nil, ErrConfig
			}
			encrypted = block.Bytes
			before, after = material[:len(material)-len(pending)], rest
		default:
			return nil, ErrConfig
		}
		pending = bytes.TrimSpace(rest)
	}
	if encrypted == nil || certificates == 0 {
		return nil, ErrConfig
	}
	// 先核对完整的身份块和实际算法，再使用密码，禁止为歧义材料继续生成可用私钥。
	key, err := decryptKafkaPKCS8(encrypted, password)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	encoded := pem.EncodeToMemory(&pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: key,
	})
	defer clear(encoded)
	result := make([]byte, 0, len(before)+len(encoded)+len(after))
	result = append(result, before...)
	result = append(result, encoded...)
	return append(result, after...), nil
}

// decryptKafkaPKCS8 业务作用：按受支持的 PBES2 合同和有界派生参数解密客户端 PKCS#8 私钥。
// 参数说明：
// - encrypted：明确类型的 EncryptedPrivateKeyInfo DER。
// - password：此密钥的原始密码；不记录诊断或保存到连接配置。
// 返回：独立解密结果，由调用方核对 PKCS#8 结构与证书配对后清除。算法、参数及填充错误统一拒绝。
func decryptKafkaPKCS8(encrypted, password []byte) ([]byte, error) {
	var inf struct {
		Algorithm  pkix.AlgorithmIdentifier
		Ciphertext []byte
	}
	rest, err := asn1.Unmarshal(encrypted, &inf)
	if err != nil || len(rest) != 0 || !inf.Algorithm.Algorithm.Equal(kafkaPBES2) ||
		len(inf.Ciphertext) == 0 || len(inf.Ciphertext)%aes.BlockSize != 0 {
		return nil, ErrConfig
	}
	var params struct {
		KDF    pkix.AlgorithmIdentifier
		Cipher pkix.AlgorithmIdentifier
	}
	rest, err = asn1.Unmarshal(inf.Algorithm.Parameters.FullBytes, &params)
	if err != nil || len(rest) != 0 || !params.KDF.Algorithm.Equal(kafkaPBKDF2) {
		return nil, ErrConfig
	}
	var keyBytes int
	switch algorithm := params.Cipher.Algorithm; {
	case algorithm.Equal(kafkaAES128):
		keyBytes = 16
	case algorithm.Equal(kafkaAES192):
		keyBytes = 24
	case algorithm.Equal(kafkaAES256):
		keyBytes = 32
	default:
		return nil, ErrConfig
	}
	var iv []byte
	rest, err = asn1.Unmarshal(params.Cipher.Parameters.FullBytes, &iv)
	if err != nil || len(rest) != 0 || len(iv) != aes.BlockSize {
		return nil, ErrConfig
	}
	var kdf struct {
		Salt       []byte
		Iterations int
		KeyBytes   int                      `asn1:"optional"`
		PRF        pkix.AlgorithmIdentifier `asn1:"optional"`
	}
	rest, err = asn1.Unmarshal(params.KDF.Parameters.FullBytes, &kdf)
	if err != nil || len(rest) != 0 || len(kdf.Salt) == 0 || len(kdf.Salt) > 128 ||
		kdf.Iterations < 1 || kdf.Iterations > 2_000_000 || kdf.KeyBytes != 0 && kdf.KeyBytes != keyBytes {
		return nil, ErrConfig
	}
	hashFunction := kafkaPKCS8PRF(kdf.PRF)
	if hashFunction == nil {
		return nil, ErrConfig
	}
	// 派生工作量依赖外部文件，必须先核对上限与算法，避免一次配置准备消耗无界 CPU。
	derived, err := pbkdf2.Key(hashFunction, string(password), kdf.Salt, kdf.Iterations, keyBytes)
	if err != nil {
		return nil, ErrConfig
	}
	defer clear(derived)
	block, err := aes.NewCipher(derived)
	if err != nil {
		return nil, ErrConfig
	}
	plaintext := make([]byte, len(inf.Ciphertext))
	cipher.NewCBCDecrypter(block, iv).CryptBlocks(plaintext, inf.Ciphertext)
	padding := int(plaintext[len(plaintext)-1])
	valid := subtle.ConstantTimeLessOrEq(1, padding) & subtle.ConstantTimeLessOrEq(padding, aes.BlockSize)
	for index := 1; index <= aes.BlockSize; index++ {
		matches := subtle.ConstantTimeByteEq(plaintext[len(plaintext)-index], byte(padding))
		valid &= 1 ^ (subtle.ConstantTimeLessOrEq(index, padding) & (1 ^ matches))
	}
	if valid == 0 {
		clear(plaintext)
		return nil, ErrConfig
	}
	return plaintext[:len(plaintext)-padding], nil
}

// kafkaPKCS8PRF 业务作用：按 PKCS#8 中的固定 HMAC 算法声明选择 PBKDF2 散列。
// 参数说明：
// - prf：可省略的算法标识，省略时解析协议规定的 HMAC-SHA1。
// 返回：已公开支持的散列构造器，未知标识或额外参数返回 nil。
func kafkaPKCS8PRF(prf pkix.AlgorithmIdentifier) func() hash.Hash {
	if encoded := prf.Parameters.FullBytes; len(encoded) != 0 && !bytes.Equal(encoded, asn1.NullBytes) {
		return nil
	}
	switch id := prf.Algorithm; {
	case len(id) == 0, id.Equal(kafkaSHA1):
		return sha1.New
	case id.Equal(kafkaSHA224):
		return sha256.New224
	case id.Equal(kafkaSHA256):
		return sha256.New
	case id.Equal(kafkaSHA384):
		return sha512.New384
	case id.Equal(kafkaSHA512):
		return sha512.New
	default:
		return nil
	}
}
