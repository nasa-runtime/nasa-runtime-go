package nanacos

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ErrConfigWriteUnconfirmed 表示没有取得有效的远端写入回执，需要从同一配置身份确认实际结果。
var ErrConfigWriteUnconfirmed = errors.New("nanacos: config write outcome is unconfirmed")

type configRPCPublish struct {
	configRPCQuery
	Content     string            `json:"content"`
	CASMD5      string            `json:"casMd5,omitempty"`
	AdditionMap map[string]string `json:"additionMap"`
}

type configRPCPublishStatus struct {
	configRPCStatus
	Message string `json:"message"`
}

// PublishCAS 业务作用：按服务端已观察到的 MD5 并发更新 YAML 文档。
// 参数说明：
// - ctx：本次写入的取消和期限。
// - dataID：当前命名空间内的确切文档标识。
// - group：该文档实际所在分组，必须非空。
// - content：新的非空 YAML 原文。
// - expectedMD5：从同一文档取得的原 MD5。
// 返回：服务端确认写入时为 true，明确摘要失配时为 false，鉴权失败或回执不确定时返回错误。
func (c *ConfigRPC) PublishCAS(ctx context.Context, dataID, group, content, expectedMD5 string) (bool, error) {
	return c.PublishCASTyped(ctx, dataID, group, content, "yaml", expectedMD5)
}

// PublishCASTyped 业务作用：把原摘要和新正文作为同一个条件写入交给 Nacos 服务端原子裁决。
// 参数说明：
// - ctx：本次令牌和写入调用共享的取消和期限。
// - dataID：目标配置文档标识。
// - group：目标分组，必须非空。
// - content：待发布的非空原文，按照受信内容类型提交。
// - contentType：Nacos 配置类型。
// - expectedMD5：同一文档先前观察到的非空服务端摘要，保留原文。
// 返回：服务端确认写入为 true，明确条件失配为 false；无法确认时返回错误而不自动重发。
func (c *ConfigRPC) PublishCASTyped(ctx context.Context, dataID, group, content, contentType, expectedMD5 string) (bool, error) {
	if c == nil || c.conn == nil {
		return false, ErrConfigClient
	}
	if strings.TrimSpace(expectedMD5) == "" || !utf8.ValidString(expectedMD5) || len(expectedMD5) > configRPCBytes ||
		!validConfigPublication(dataID, group, content, contentType) {
		return false, ErrConfigReference
	}
	// 只有服务端在同次写入中比较原 MD5 才能阻止并发覆盖；不能改用先读后无条件发布。
	return c.publishDocument(ctx, dataID, group, content, contentType, expectedMD5)
}

// validConfigPublication 业务作用：在访问令牌和远端之前检查配置发布的确切作用域及原文边界。
// 参数说明：
// - dataID：文档标识。
// - group：已明确提供的实际分组。
// - content：待写入的正文，保留其中有效空白。
// - contentType：提交给 Nacos 的原类型。
// 返回：基本身份、非空内容和编码有效时为 true，最终消息还受 RPC 帧预算约束。
func validConfigPublication(dataID, group, content, contentType string) bool {
	return validConfigCoordinate(dataID, 256) && validConfigCoordinate(group, 128) &&
		len(content) <= configRPCBytes && utf8.ValidString(content) && strings.TrimSpace(content) != "" &&
		len(contentType) <= configRPCBytes && utf8.ValidString(contentType) && strings.TrimSpace(contentType) != ""
}

// publishDocument 业务作用：按同一原生会话提交一次写入并按类型裁决确定回执。
// 参数说明：
// - ctx：当前操作的取消和期限。
// - dataID：已校验的配置标识。
// - group：已校验的分组。
// - content：已校验的原文本。
// - contentType：业务明确选择的 Nacos 内容类型。
// - expectedMD5：条件写入的原摘要，为空表示调用方明确选择普通发布。
// 返回：成功及明确摘要冲突可分别裁决，权限失败或不确定回执保留错误身份。
func (c *ConfigRPC) publishDocument(ctx context.Context, dataID, group, content, contentType, expectedMD5 string) (bool, error) {
	response, err := c.invokeOnce(ctx, "ConfigPublishRequest", configRPCPublish{
		configRPCQuery: configRPCQuery{
			DataID:    dataID,
			Group:     group,
			Tenant:    c.options.Namespace,
			RequestID: strconv.FormatUint(c.next.Add(1), 10),
		},
		Content:     content,
		CASMD5:      expectedMD5,
		AdditionMap: map[string]string{"type": contentType},
	}, true)
	if err != nil {
		return false, err
	}
	var result configRPCPublishStatus
	if response.decode("ConfigPublishResponse", &result) != nil {
		return false, errors.Join(ErrConfigWriteUnconfirmed, ErrConfigResponse)
	}
	if result.validSuccess() {
		return true, nil
	}
	if result.ResultCode == nil || *result.ResultCode == 200 || result.ErrorCode == nil ||
		result.Success == nil || *result.Success {
		return false, errors.Join(ErrConfigWriteUnconfirmed, ErrConfigResponse)
	}
	switch *result.ErrorCode {
	case 401, 403:
		return false, ErrAuthentication
	case 409:
		if expectedMD5 != "" {
			return false, nil
		}
	case 500:
		// 兼容将 CAS 冲突归类为 500 的响应，只有原协议的完整摘要失配证据可以视为未写入。
		if expectedMD5 != "" && strings.Contains(result.Message, "Cas publish fail") &&
			strings.Contains(result.Message, "md5 may have changed") {
			return false, nil
		}
	}
	return false, ErrConfigRequest
}
