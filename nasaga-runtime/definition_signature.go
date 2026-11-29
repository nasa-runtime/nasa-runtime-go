package nasaga_runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"nasa/ncrypto"
)

const definitionArtifactFormat = "nasaga-definition-json"

var ErrDefinitionSignature = errors.New("nasaga: invalid definition signature or signing key")

// SignedDefinitionArtifact 固定部署方 Ed25519 公钥对应的签名和原始定义。签名后可复用同一份发布制品。
type SignedDefinitionArtifact struct {
	artifact  DefinitionArtifact
	sha256    string
	keyID     string
	signature string
}

// Sign 业务作用：独立认证完整规范文档及其发布归属，保留签名所用的原始字节。
// 参数说明：
// - keyID：Registry 信任的 1 至 128 字节小写签名密钥名。
// - privateKeyBase64：以 Base64 编码的 Ed25519 PKCS#8 私钥。
// 返回：含原文、正文摘要和 Ed25519 签名的不可变制品。失败只返回固定分类，不保留私钥。
func (a DefinitionArtifact) Sign(keyID, privateKeyBase64 string) (SignedDefinitionArtifact, error) {
	if a.document == "" {
		return SignedDefinitionArtifact{}, ErrDefinition
	}
	if !validStructured(keyID) || keyID != strings.ToLower(keyID) || privateKeyBase64 == "" ||
		strings.TrimSpace(privateKeyBase64) != privateKeyBase64 || strings.ContainsAny(privateKeyBase64, "\r\n") {
		// 密钥别名或格式不明确时拒绝签名，避免制品绑定到不同 Registry 信任记录。
		return SignedDefinitionArtifact{}, ErrDefinitionSignature
	}
	signature, err := ncrypto.SignEd25519(a.document, privateKeyBase64)
	if err != nil {
		return SignedDefinitionArtifact{}, ErrDefinitionSignature
	}
	digest := sha256.Sum256([]byte(a.document))
	return SignedDefinitionArtifact{
		artifact:  a,
		sha256:    hex.EncodeToString(digest[:]),
		keyID:     strings.Clone(keyID),
		signature: signature,
	}, nil
}

// Artifact 业务作用：公开本次签名绑定的原制品，供宿主核对待发布身份和 seal。
// 参数说明: 无。
// 返回：原不可变定义值，零值签名制品返回空定义。
func (s SignedDefinitionArtifact) Artifact() DefinitionArtifact {
	return s.artifact
}

// MarshalJSON 业务作用：按 Registry 合同封装已签名的规范文档，不重建或替换其中的原始签名字节。
// 参数说明: 无。
// 返回：完整签名信封。未曾合法签名的零值拒绝编码。
func (s SignedDefinitionArtifact) MarshalJSON() ([]byte, error) {
	if s.signature == "" {
		return nil, ErrDefinitionSignature
	}
	wire := struct {
		Format            string `json:"format"`
		CanonicalDocument string `json:"canonical_document"`
		SHA256            string `json:"sha256"`
		SigningKeyID      string `json:"signing_key_id"`
		Signature         string `json:"signature"`
	}{
		Format:            definitionArtifactFormat,
		CanonicalDocument: s.artifact.document,
		SHA256:            s.sha256,
		SigningKeyID:      s.keyID,
		Signature:         s.signature,
	}
	return json.Marshal(wire)
}

// String 业务作用：签名制品的诊断仅用于识别类型。
// 参数说明: 无。
// 返回：固定摘要，隐藏制品正文、签名与密钥身份。
func (s SignedDefinitionArtifact) String() string {
	return "nasaga.SignedDefinitionArtifact"
}

// GoString 业务作用：详细格式化时维持签名材料的私有性。
// 参数说明: 无。
// 返回：与 String 相同的固定摘要。
func (s SignedDefinitionArtifact) GoString() string {
	return s.String()
}
