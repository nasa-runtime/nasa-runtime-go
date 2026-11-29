package nasaga_runtime

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	ErrStartRequest = errors.New("nasaga: invalid start request")
	ErrStartReceipt = errors.New("nasaga: unconfirmed start receipt")
)

// Optional 保留协议字段缺失与零值的区别；Present 为 false 时忽略 Value。
type Optional[T any] struct {
	Value   T
	Present bool
}

// StartRequest 描述发往协调服务的启动意图；构造期间调用方不得并发改写引用参数。
type StartRequest struct {
	TenantID                 string
	SagaID                   string
	Workflow                 string
	DefinitionVersion        uint32
	ExpectedDefinitionDigest string
	BusinessKey              string
	TriggerID                string
	DeadlineAtMillis         Optional[int64]
	Input                    json.RawMessage
	Payload                  *Payload
	Traceparent              string
}

// StartIdentity 是响应必须匹配的冻结业务身份，不包含传输尝试的 nonce。
type StartIdentity struct {
	TenantID                 string
	SagaID                   string
	Workflow                 string
	DefinitionVersion        uint32
	ExpectedDefinitionDigest string
	BusinessKey              string
}

// StartIntent 固定一次业务发起的正文、身份和链路上下文；重试只更新传输认证。
type StartIntent struct {
	body       []byte
	bodySHA256 string
	identity   StartIdentity
	deadline   Optional[int64]
	trace      string
}

// NewStartIntent 业务作用：在第一次发送前冻结业务身份和最终 HTTP 正文，防止重试改变业务意图。
// 参数说明：
// - request：身份、定义前置条件、可选业务期限和互斥的 Input/Payload；TriggerID 在所有重试中保持不变。
// - maximum：最终 HTTP 正文的正字节上限，不包含 HTTP header。
// 返回：可并发读取的意图；非法身份、链路、正文或容量返回错误，零值意图不能确认收据。
func NewStartIntent(request StartRequest, maximum int) (StartIntent, error) {
	identity := request.startIdentity()
	if maximum <= 0 || !validStartIdentity(identity, request.TriggerID, request.Traceparent) ||
		request.Input != nil && request.Payload != nil {
		return StartIntent{}, ErrStartRequest
	}
	if len(request.Input) > maximum || request.Payload != nil && len(request.Payload.body) > maximum {
		return StartIntent{}, ErrBodyTooLarge
	}
	if request.Input != nil && !validJSONDocument(request.Input) {
		return StartIntent{}, ErrStartRequest
	}
	// 业务 JSON 直接拼入已校验的协议位置，避免重新序列化改变大整数、重复键或空白。
	body := []byte{'{'}
	body = appendStartField(body, "tenant_id", request.TenantID)
	body = appendStartField(body, "saga_id", request.SagaID)
	body = appendStartField(body, "workflow", request.Workflow)
	body = appendStartField(body, "definition_version", request.DefinitionVersion)
	if request.ExpectedDefinitionDigest != "" {
		body = appendStartField(body, "expected_definition_digest", request.ExpectedDefinitionDigest)
	}
	body = appendStartField(body, "business_key", request.BusinessKey)
	body = appendStartField(body, "trigger_id", request.TriggerID)
	if request.DeadlineAtMillis.Present {
		body = appendStartField(body, "deadline_at_ms", request.DeadlineAtMillis.Value)
	}
	if request.Input != nil {
		body = append(body, `,"input":`...)
		body = append(body, request.Input...)
	}
	if request.Payload != nil {
		encoded, err := request.Payload.MarshalJSON()
		if err != nil {
			return StartIntent{}, err
		}
		body = append(body, `,"payload":`...)
		body = append(body, encoded...)
	}
	body = append(body, '}')
	if len(body) > maximum {
		return StartIntent{}, ErrBodyTooLarge
	}
	// 外层对象也占用 JSON 深度，只有完整 wire 文档满足边界才允许成为可发送意图。
	if !validJSONDocument(body) {
		return StartIntent{}, ErrStartRequest
	}
	return freezeStartIntent(body, identity, request.DeadlineAtMillis, request.Traceparent), nil
}

// startIdentity 业务作用：从业务发起请求提取必须由协调服务收据确认的身份。
// 参数说明: 无。
// 返回：独立身份值，字段合法性由发起入口裁决。
func (r StartRequest) startIdentity() StartIdentity {
	return StartIdentity{
		TenantID:                 r.TenantID,
		SagaID:                   r.SagaID,
		Workflow:                 r.Workflow,
		DefinitionVersion:        r.DefinitionVersion,
		ExpectedDefinitionDigest: r.ExpectedDefinitionDigest,
		BusinessKey:              r.BusinessKey,
	}
}

// validStartIdentity 业务作用：让直接发起和持久投递复用相同的业务身份与链路约束。
// 参数说明：
// - identity：协调服务应确认的租户、实例、流程、定义和业务键。
// - trigger：全部传输尝试保持一致的触发身份。
// - trace：可选原始传输链路上下文。
// 返回：身份和链路符合固定合同为 true。
func validStartIdentity(identity StartIdentity, trigger, trace string) bool {
	return validOpaque(identity.TenantID, 256) && validOpaque(identity.SagaID, 256) &&
		validStructured(identity.Workflow) && identity.DefinitionVersion != 0 &&
		validOpaque(identity.BusinessKey, 256) && validOpaque(trigger, 190) &&
		(identity.ExpectedDefinitionDigest == "" || lowerHex(identity.ExpectedDefinitionDigest, 64)) &&
		(trace == "" || validTraceparent(trace))
}

// freezeStartIntent 业务作用：把已核对的精确正文、收据身份和业务期限绑定到同一次发起。
// 参数说明：
// - body：已经验证且由意图独占的原始 JSON。
// - identity：从同一正文取得的业务身份。
// - deadline：从同一正文取得的可选业务期限。
// - trace：经过验证的原链路上下文。
// 返回：可重复签名和确认收据的原始发起意图。
func freezeStartIntent(body []byte, identity StartIdentity, deadline Optional[int64], trace string) StartIntent {
	digest := sha256.Sum256(body)
	return StartIntent{
		body:       body,
		bodySHA256: hex.EncodeToString(digest[:]),
		identity:   identity,
		deadline:   deadline,
		trace:      trace,
	}
}

// appendStartField 业务作用：编码由内部固定名称和已校验标量组成的启动协议字段。
// 参数说明：
// - body：尚未闭合的启动对象。
// - name：内部固定的协议字段名。
// - value：已校验的 string、uint32 或 int64 值。
// 返回：追加标准 JSON 标量后的缓冲区，不处理业务正文。
func appendStartField(body []byte, name string, value any) []byte {
	if len(body) > 1 {
		body = append(body, ',')
	}
	key, _ := json.Marshal(name)
	encoded, _ := json.Marshal(value)
	body = append(body, key...)
	body = append(body, ':')
	return append(body, encoded...)
}

// Body 业务作用：提供签名与发送需要使用的冻结原文，隔离外部切片修改。
// 参数说明: 无。
// 返回：正文独立副本；零值意图返回空正文。
func (s StartIntent) Body() []byte {
	return bytes.Clone(s.body)
}

// BodySHA256 业务作用：提供持久化或传递原始正文时的完整性校验值。
// 参数说明: 无。
// 返回：正文 SHA-256 小写 hex；它不等于服务端语义 request_digest，零值意图返回空字符串。
func (s StartIntent) BodySHA256() string {
	return s.bodySHA256
}

// Identity 业务作用：提供同一业务意图必须保持的响应身份条件。
// 参数说明: 无。
// 返回：独立值副本，调用方改写不影响后续收据校验。
func (s StartIntent) Identity() StartIdentity {
	return s.identity
}

// Traceparent 业务作用：在各次传输中保持发起时的合法链路上下文。
// 参数说明: 无。
// 返回：固定的 traceparent；未配置时为空字符串。
func (s StartIntent) Traceparent() string {
	return s.trace
}

// String 业务作用：允许观察意图容量而不暴露业务正文、身份和完整性摘要。
// 参数说明: 无。
// 返回：仅含正文大小的脱敏文本。
func (s StartIntent) String() string {
	return fmt.Sprintf("nasaga.StartIntent{body_bytes:%d}", len(s.body))
}

// GoString 业务作用：阻止详细格式化展开冻结的业务意图。
// 参数说明: 无。
// 返回：与 String 相同的脱敏文本。
func (s StartIntent) GoString() string {
	return s.String()
}

// validOpaque 业务作用：限制跨存储和审计边界的业务身份，禁止隐式 trim 与控制字符。
// 参数说明：
// - value：原始身份文本。
// - maximum：UTF-8 字节上限。
// 返回：非空、UTF-8 有效且符合字节及字符边界时为 true。
func validOpaque(value string, maximum int) bool {
	if value == "" || len(value) > maximum || !utf8.ValidString(value) || strings.TrimSpace(value) != value {
		return false
	}
	for _, c := range value {
		if unicode.IsControl(c) {
			return false
		}
	}
	return true
}

// validTraceparent 业务作用：只传播具有非零 trace/span 身份的 W3C traceparent v00。
// 参数说明：
// - value：未做 trim 或大小写转换的 header 值。
// 返回：版本、分隔符和小写 hex 身份完整合法时为 true。
func validTraceparent(value string) bool {
	parts := strings.Split(value, "-")
	return len(parts) == 4 && parts[0] == "00" && lowerHex(parts[1], 32) && lowerHex(parts[2], 16) &&
		lowerHex(parts[3], 2) && parts[1] != strings.Repeat("0", 32) && parts[2] != strings.Repeat("0", 16)
}

// protocolUint 业务作用：读取精确的非负整数协议字段，不经 float64 中转而丢失顺序证据。
// 参数说明：
// - raw：完整 JSON 字段值。
// - bits：目标无符号整数的位数。
// 返回：十进制整数；null、负号、浮点、指数或越界均拒绝。
func protocolUint(raw []byte, bits int) (uint64, error) {
	value := string(bytes.TrimSpace(raw))
	if value == "" || strings.IndexFunc(value, func(c rune) bool {
		return c < '0' || c > '9'
	}) >= 0 {
		return 0, ErrStartReceipt
	}
	result, err := strconv.ParseUint(value, 10, bits)
	if err != nil {
		return 0, ErrStartReceipt
	}
	return result, nil
}
