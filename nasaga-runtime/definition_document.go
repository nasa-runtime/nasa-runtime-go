package nasaga_runtime

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
)

type definitionDocument struct {
	Tenant            string                   `json:"tenant"`
	WorkflowOwner     string                   `json:"workflow_owner"`
	Workflow          string                   `json:"workflow"`
	DefinitionVersion uint32                   `json:"definition_version"`
	Steps             []definitionStepDocument `json:"steps"`
	Seal              string                   `json:"seal"`
}

type definitionStepDocument struct {
	PayloadContract *definitionPayloadDocument `json:"payload_contract,omitempty"`
	Name            string                     `json:"name"`
	Owner           string                     `json:"owner"`
	Compensation    DefinitionCompensation     `json:"compensation"`
	CancelMode      DefinitionCancelMode       `json:"cancel_mode"`
	Resolution      any                        `json:"resolution"`
	TimeoutMillis   uint64                     `json:"timeout_ms"`
	TimeoutPolicy   DefinitionTimeoutPolicy    `json:"timeout_policy"`
}

type definitionResolutionDocument struct {
	Mode         DefinitionResolutionMode `json:"mode"`
	BudgetMillis uint64                   `json:"budget_ms"`
}

type definitionPayloadDocument struct {
	ContentType string `json:"content_type"`
	SchemaID    string `json:"schema_id"`
}

// 定义步骤始终包含这些字段。合法值和分隔词只会增加字节数。
const minDefinitionStepJSONSize = len(`{"name":"","owner":"","compensation":"","cancel_mode":"","resolution":null,"timeout_ms":0,"timeout_policy":""}`)

// freezeDefinitionStep 业务作用：确认步骤执行、取消、补偿与未知裁决合同后冻结可发布投影。
// 参数说明：
// - step：步骤的业务声明及可选正文合同。
// - final：步骤是否位于正向序列末尾。
// 返回：全字段合法时交付封闭文档。非法 pivot、互斥模式或非正期限时拒绝。
func freezeDefinitionStep(step DefinitionStep, final bool) (definitionStepDocument, error) {
	if !validStructured(step.Name) || !validStructured(step.Owner) || step.TimeoutMillis == 0 ||
		step.TimeoutPolicy != DefinitionAcceptLateSuccess && step.TimeoutPolicy != DefinitionCompensateLateSuccess {
		return definitionStepDocument{}, ErrDefinition
	}
	switch step.Compensation {
	case DefinitionCompensable:
	case DefinitionNonCompensable:
		// 不可补偿的效果只允许出现在末尾，迟到成功也不能触发会留下该效果的补偿。
		if !final || step.TimeoutPolicy == DefinitionCompensateLateSuccess {
			return definitionStepDocument{}, ErrDefinition
		}
	default:
		return definitionStepDocument{}, ErrDefinition
	}
	var resolution any
	switch step.CancelMode {
	case DefinitionLocalFenceable:
		if step.Resolution != (DefinitionResolution{}) {
			return definitionStepDocument{}, ErrDefinition
		}
		resolution = "forbidden"
	case DefinitionExternallyCancellable, DefinitionResolveOnly:
		mode := step.Resolution.Mode
		// 库外效果可能只有未知结论，必须同时声明具体裁决通道与有限预算。
		if step.Resolution.BudgetMillis == 0 || mode != DefinitionResolveCallback && mode != DefinitionResolvePoll && mode != DefinitionResolveManual {
			return definitionStepDocument{}, ErrDefinition
		}
		resolution = definitionResolutionDocument{
			Mode:         mode,
			BudgetMillis: step.Resolution.BudgetMillis,
		}
	default:
		return definitionStepDocument{}, ErrDefinition
	}
	result := definitionStepDocument{
		Name:          step.Name,
		Owner:         step.Owner,
		Compensation:  step.Compensation,
		CancelMode:    step.CancelMode,
		Resolution:    resolution,
		TimeoutMillis: step.TimeoutMillis,
		TimeoutPolicy: step.TimeoutPolicy,
	}
	if payload := step.PayloadContract; payload != nil {
		if !validPayloadContract(payload.ContentType, payload.SchemaID) {
			return definitionStepDocument{}, ErrDefinition
		}
		// 缺省 JSON 正文合同沿用未声明 payload_contract 时的流程身份。
		if payload.ContentType != "application/json" || payload.SchemaID != "" {
			result.PayloadContract = &definitionPayloadDocument{
				ContentType: payload.ContentType,
				SchemaID:    payload.SchemaID,
			}
		}
	}
	return result, nil
}

// digestDefinition 业务作用：以固定长度前缀覆盖流程身份、步骤顺序与每一步的完整业务语义。
// 参数说明：
// - document：已校验流程标识和步骤合同的内部文档。
// 返回：约定的流程 seal，流程名、版本与每一步的归属和语义均进入摘要。
func digestDefinition(document definitionDocument) string {
	digest := sha256.New()
	var version [4]byte
	var count [8]byte
	binary.BigEndian.PutUint32(version[:], document.DefinitionVersion)
	binary.BigEndian.PutUint64(count[:], uint64(len(document.Steps)))
	writeSagaIdentityFields(digest, []byte(document.Workflow), version[:], count[:])
	for _, step := range document.Steps {
		if payload := step.PayloadContract; payload != nil {
			writeSagaIdentityFields(digest, []byte("payload-contract"), []byte(payload.ContentType), []byte(payload.SchemaID))
		}
		var allowed byte
		var mode []byte
		var resolutionMillis, timeoutMillis [16]byte
		if resolution, enabled := step.Resolution.(definitionResolutionDocument); enabled {
			allowed = 1
			mode = []byte(resolution.Mode)
			binary.BigEndian.PutUint64(resolutionMillis[8:], resolution.BudgetMillis)
		}
		binary.BigEndian.PutUint64(timeoutMillis[8:], step.TimeoutMillis)
		writeSagaIdentityFields(
			digest,
			[]byte(step.Name),
			[]byte(step.Owner),
			[]byte(step.Compensation),
			[]byte(step.CancelMode),
			[]byte{allowed},
			mode,
			resolutionMillis[:],
			timeoutMillis[:],
			[]byte(step.TimeoutPolicy),
		)
	}
	return hex.EncodeToString(digest.Sum(nil))
}

// writeSagaIdentityFields 业务作用：在 Saga 合同摘要和身份派生中为每个业务字段保存无歧义的字节边界。
// 参数说明：
// - encoded：当前派生独占且写入不会失败的内存缓冲或摘要状态。
// - fields：以协议顺序写入的各字段原始字节。
// 返回：无。所有字段及其精确长度均进入原派生输入。
func writeSagaIdentityFields(encoded io.Writer, fields ...[]byte) {
	var size [8]byte
	for _, field := range fields {
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		_, _ = encoded.Write(size[:])
		_, _ = encoded.Write(field)
	}
}

// encodeDefinitionDocument 业务作用：生成供原 Registry 验证的紧凑定序 UTF-8 JSON 签名原文。
// 参数说明：
// - document：已冻结的字段结构和完整流程 seal。
// - maximum：待签名字节的最大容量。
// 返回：保留协议字段顺序、原始字符和完整数字的文档，超限不得签名。
func encodeDefinitionDocument(document definitionDocument, maximum int) (string, error) {
	raw, err := encodeCanonicalSagaJSON(document)
	if err != nil {
		return "", ErrDefinition
	}
	if len(raw) > maximum {
		return "", ErrBodyTooLarge
	}
	return string(raw), nil
}

// encodeCanonicalSagaJSON 业务作用：生成跨客户端可独立计算摘要的紧凑定序 Saga JSON。
// 参数说明：
// - value：按原协议顺序定义的字段投影。
// 返回：使用原字符的独占 UTF-8 编码，无法序列化时返回错误。
func encodeCanonicalSagaJSON(value any) ([]byte, error) {
	var output bytes.Buffer
	encoder := json.NewEncoder(&output)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return restoreSagaJSONSeparators(bytes.TrimSuffix(output.Bytes(), []byte{'\n'})), nil
}

// restoreSagaJSONSeparators 业务作用：还原规范 JSON 中的 UTF-8 行分隔符，使原文在不同 SDK 中保持一致。
// 参数说明：
// - raw：由标准编码器产生的完整有效 JSON，独占可改写缓冲区。
// 返回：保留原始字段语义的同缓冲区切片。输入包含的反斜线转义文本保持原样。
func restoreSagaJSONSeparators(raw []byte) []byte {
	document := raw[:0]
	for {
		index := bytes.IndexByte(raw, '\\')
		if index < 0 {
			return append(document, raw...)
		}
		document = append(document, raw[:index]...)
		raw = raw[index:]
		switch {
		case bytes.HasPrefix(raw, []byte(`\u2028`)):
			document = append(document, "\u2028"...)
			raw = raw[6:]
		case bytes.HasPrefix(raw, []byte(`\u2029`)):
			document = append(document, "\u2029"...)
			raw = raw[6:]
		default:
			// 编码器已确认普通转义完整。一起越过转义对，避免把字面反斜线后的文本当作分隔符。
			document = append(document, raw[:2]...)
			raw = raw[2:]
		}
	}
}
