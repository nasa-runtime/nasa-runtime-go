package nasaga_runtime

import (
	"bytes"
	"encoding/json"
	"errors"
)

// decodeDefinitionRecord 业务作用：读取协调服务的完整原定义记录，不通过宽松转换改变持久事实。
// 参数说明：
// - body：已校验语法和大小的 Registry 响应。
// 返回：保留生命周期、版本与日期语义的完整记录。缺失、重复、未知字段或无效封印拒绝。
func decodeDefinitionRecord(body []byte) (DefinitionRecord, error) {
	fields, err := protocolObject(body, []string{
		"artifact",
		"lifecycle",
		"catalog_generation",
		"published_at_ms",
		"activated_at_ms",
	})
	if err != nil || len(fields) != 5 {
		return DefinitionRecord{}, ErrDefinitionRecord
	}
	state, stateErr := protocolString(fields["lifecycle"])
	generation, generationErr := protocolUint(fields["catalog_generation"], 64)
	published, publishedErr := optionalMillis(fields["published_at_ms"])
	activated, activatedErr := optionalMillis(fields["activated_at_ms"])
	if errors.Join(stateErr, generationErr, publishedErr, activatedErr) != nil || !published.Present {
		return DefinitionRecord{}, ErrDefinitionRecord
	}
	lifecycle := DefinitionLifecycle(state)
	switch lifecycle {
	case DefinitionCandidate, DefinitionActive, DefinitionDeprecated, DefinitionRetired:
	default:
		return DefinitionRecord{}, ErrDefinitionRecord
	}
	artifact, err := decodeDefinitionArtifact(fields["artifact"], len(body))
	if err != nil {
		return DefinitionRecord{}, err
	}
	return DefinitionRecord{
		Artifact:          artifact,
		Lifecycle:         lifecycle,
		CatalogGeneration: generation,
		PublishedAtMillis: published.Value,
		ActivatedAtMillis: activated,
	}, nil
}

// decodeDefinitionArtifact 业务作用：重建服务端原定义并独立核验流程 seal。
// 参数说明：
// - raw：有界 JSON 回执内的制品对象。
// - maximum：当前整个响应所持有的字节上限。
// 返回：规则与 seal 全部成立的不可变制品。任一不符都使回执不能确认持久定义。
func decodeDefinitionArtifact(raw json.RawMessage, maximum int) (DefinitionArtifact, error) {
	fields, err := protocolObject(raw, []string{
		"tenant",
		"workflow_owner",
		"workflow",
		"definition_version",
		"steps",
		"seal",
	})
	if err != nil || len(fields) != 6 {
		return DefinitionArtifact{}, ErrDefinitionRecord
	}
	tenant, tenantErr := protocolString(fields["tenant"])
	owner, ownerErr := protocolString(fields["workflow_owner"])
	workflow, workflowErr := protocolString(fields["workflow"])
	version, versionErr := protocolUint(fields["definition_version"], 32)
	seal, sealErr := protocolString(fields["seal"])
	if errors.Join(tenantErr, ownerErr, workflowErr, versionErr, sealErr) != nil || !lowerHex(seal, 64) {
		return DefinitionArtifact{}, ErrDefinitionRecord
	}
	steps := json.NewDecoder(bytes.NewReader(fields["steps"]))
	open, err := steps.Token()
	if err != nil || open != json.Delim('[') {
		return DefinitionArtifact{}, ErrDefinitionRecord
	}
	spec := DefinitionSpec{
		Key: DefinitionKey{
			TenantID: tenant,
			Workflow: workflow,
			Version:  uint32(version),
		},
		Owner: owner,
	}
	for steps.More() {
		// 逐项使用有效定义的字节下界，拒绝用大量短值扩大接收方内存占用。
		if len(spec.Steps) >= maximum/minDefinitionStepJSONSize {
			return DefinitionArtifact{}, ErrDefinitionRecord
		}
		var rawStep json.RawMessage
		if err := steps.Decode(&rawStep); err != nil {
			return DefinitionArtifact{}, ErrDefinitionRecord
		}
		step, err := decodeDefinitionStep(rawStep)
		if err != nil {
			return DefinitionArtifact{}, err
		}
		spec.Steps = append(spec.Steps, step)
	}
	close, err := steps.Token()
	if err != nil || close != json.Delim(']') {
		return DefinitionArtifact{}, ErrDefinitionRecord
	}
	artifact, err := NewDefinitionArtifact(spec, maximum)
	// 只有按当前合同行为重算的 seal 可以作为此次发布或读取的流程证据。
	if err != nil || artifact.seal != seal {
		return DefinitionArtifact{}, ErrDefinitionRecord
	}
	return artifact, nil
}

// decodeDefinitionStep 业务作用：从 Registry 的只读投影提取有序步骤和原失败边界。
// 参数说明：
// - raw：服务端制品中的单一合法 JSON 步骤。
// 返回：保持原字段的声明，随后由同一构造入口裁决流程及步骤组合。
func decodeDefinitionStep(raw json.RawMessage) (DefinitionStep, error) {
	fields, err := protocolObject(raw, []string{
		"payload_contract",
		"name",
		"owner",
		"compensation",
		"cancel_mode",
		"resolution",
		"timeout_ms",
		"timeout_policy",
	})
	if err != nil {
		return DefinitionStep{}, ErrDefinitionRecord
	}
	name, nameErr := protocolString(fields["name"])
	owner, ownerErr := protocolString(fields["owner"])
	compensation, compensationErr := protocolString(fields["compensation"])
	cancelMode, cancelErr := protocolString(fields["cancel_mode"])
	timeout, timeoutErr := protocolUint(fields["timeout_ms"], 64)
	timeoutPolicy, policyErr := protocolString(fields["timeout_policy"])
	resolution, resolutionErr := decodeDefinitionResolution(fields["resolution"])
	payload, payloadErr := decodeDefinitionPayload(fields["payload_contract"])
	if errors.Join(nameErr, ownerErr, compensationErr, cancelErr, timeoutErr, policyErr, resolutionErr, payloadErr) != nil {
		return DefinitionStep{}, ErrDefinitionRecord
	}
	return DefinitionStep{
		Name:            name,
		Owner:           owner,
		Compensation:    DefinitionCompensation(compensation),
		CancelMode:      DefinitionCancelMode(cancelMode),
		TimeoutMillis:   timeout,
		TimeoutPolicy:   DefinitionTimeoutPolicy(timeoutPolicy),
		Resolution:      resolution,
		PayloadContract: payload,
	}, nil
}

// decodeDefinitionResolution 业务作用：读取步骤已冻结的 Unknown 裁决形态。
// 参数说明：
// - raw：原步骤中的文本或显式解决合同。
// 返回：原裁决模式和期限。缺失、损坏或混合投影时拒绝。
func decodeDefinitionResolution(raw json.RawMessage) (DefinitionResolution, error) {
	if value, err := protocolString(raw); err == nil && value == "forbidden" {
		return DefinitionResolution{}, nil
	}
	fields, err := protocolObject(raw, []string{
		"mode",
		"budget_ms",
	})
	if err != nil {
		return DefinitionResolution{}, ErrDefinitionRecord
	}
	mode, modeErr := protocolString(fields["mode"])
	budget, budgetErr := protocolUint(fields["budget_ms"], 64)
	if modeErr != nil || budgetErr != nil {
		return DefinitionResolution{}, ErrDefinitionRecord
	}
	// 有效的外部合约必须给出真实模式和期限，否则同一投影可能被当作本地步骤。
	if mode == "" || budget == 0 {
		return DefinitionResolution{}, ErrDefinitionRecord
	}
	return DefinitionResolution{
		Mode:         DefinitionResolutionMode(mode),
		BudgetMillis: budget,
	}, nil
}

// decodeDefinitionPayload 业务作用：保留步骤的原媒体类型和 schema，显式缺席沿用默认 JSON。
// 参数说明：
// - raw：原响应中可缺省的 payload_contract 字段。
// 返回：完整自定义约束，缺省时为空，错型或字段不完整时拒绝。
func decodeDefinitionPayload(raw json.RawMessage) (*DefinitionPayloadContract, error) {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil
	}
	fields, err := protocolObject(raw, []string{
		"content_type",
		"schema_id",
	})
	if err != nil {
		return nil, ErrDefinitionRecord
	}
	contentType, typeErr := protocolString(fields["content_type"])
	schemaID, schemaErr := protocolString(fields["schema_id"])
	if typeErr != nil || schemaErr != nil {
		return nil, ErrDefinitionRecord
	}
	return &DefinitionPayloadContract{
		ContentType: contentType,
		SchemaID:    schemaID,
	}, nil
}
