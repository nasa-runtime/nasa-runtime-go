package job

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

const MaxFanoutDeliveryRootProofBytes = 16 * 1024

type fanoutDeliveryRootProof struct {
	Config             RuntimeConfig
	LayoutFingerprint  string
	RuntimeFingerprint string
	RootScheduleShard  uint32
	Keys               [9]string
	Arguments          [37]string
}

// fanoutDeliveryRootProof 业务作用：从原私有等待链冻结有界普通根合同，使实际投递保存后续可复验的原坐标与固定窗口。
// 参数说明：
// - waiting：当前投递计划持有的真实完整等待链，不从公开描述重建。
// 返回：最多16KiB的确定JSON及其SHA256；原参数形状、文本类型或预算不成立拒绝。仅编码元数据，不包含分片参数正文、不读时钟或执行I/O，调用方须覆盖Source责任。
func (s *runtimeProfileState) fanoutDeliveryRootProof(waiting *fanoutRootWaitingRequestState) (string, string, error) {
	_, _, keys, args, err := s.fanoutRootWaitingPlan(waiting)
	if err != nil || len(keys) != 9 || len(args) != 37 {
		return "", "", ErrFanoutDeliveryRequest
	}
	proof := fanoutDeliveryRootProof{
		Config:             s.description.Config,
		LayoutFingerprint:  s.layout.description.Fingerprint,
		RuntimeFingerprint: s.description.Fingerprint,
		RootScheduleShard:  waiting.description.RootScheduleShard,
	}
	copy(proof.Keys[:], keys)
	for i, value := range args {
		text, ok := value.(string)
		if !ok {
			return "", "", ErrFanoutDeliveryRequest
		}
		proof.Arguments[i] = text
	}
	return encodeFanoutDeliveryRootProof(proof)
}

// encodeFanoutDeliveryRootProof 业务作用：为原持久普通根合同生成相同的规范字节与摘要。
// 参数说明：
// - proof：已经派生固定路由和完整原参数的普通根证明。
// 返回：有界证明及 SHA256，超过存储预算时拒绝。
func encodeFanoutDeliveryRootProof(proof fanoutDeliveryRootProof) (string, string, error) {
	body, err := json.Marshal(proof)
	if err != nil || len(body) > MaxFanoutDeliveryRootProofBytes {
		return "", "", ErrFanoutDeliveryRequest
	}
	digest := sha256.Sum256(body)
	return string(body), hex.EncodeToString(digest[:]), nil
}
