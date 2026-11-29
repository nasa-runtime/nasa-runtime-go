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

// PublishInitial 业务作用：仅在权威查询明确缺席后提交普通首次发布，避免覆盖已经可见的配置。
// 参数说明：
// - ctx：预读与发布共用的取消和期限。
// - dataID：当前命名空间中的确切配置文档标识。
// - group：确切分组，必须非空。
// - content：非空配置正文。
// - contentType：交给 Nacos 的正文类型。
// 返回：已可见时返回 false，发布确认时返回 true。预读和发布是两次操作，并发首发应由宿主用唯一身份协调。
func (c *ConfigRPC) PublishInitial(ctx context.Context, dataID, group, content, contentType string) (bool, error) {
	if c == nil || c.conn == nil {
		return false, ErrConfigClient
	}
	if !validConfigPublication(dataID, group, content, contentType) {
		return false, ErrConfigReference
	}
	_, present, err := c.FetchOptional(ctx, dataID, group)
	if err != nil || present {
		return false, err
	}
	// 只有明确缺席允许首次发布，已有内容、拒绝和不完整查询都不能进入无条件写入。
	return c.publishDocument(ctx, dataID, group, content, contentType, "")
}

// Remove 业务作用：请求服务端删除原命名空间及确切分组下的一份配置。
// 参数说明：
// - ctx：本次鉴权、删除及回执的取消和期限。
// - dataID：确切目标文档标识。
// - group：确切分组，必须非空。
// 返回：服务端明确接受删除为 true。权限或回执不确定时返回错误，已读业务视图由宿主观察更新。
func (c *ConfigRPC) Remove(ctx context.Context, dataID, group string) (bool, error) {
	if c == nil || c.conn == nil {
		return false, ErrConfigClient
	}
	if !validConfigCoordinate(dataID, 256) || !validConfigCoordinate(group, 128) {
		return false, ErrConfigReference
	}
	// 删除只提交当前来源和完整文档身份，结果不确定时不能自动重放或撤销已读视图。
	response, err := c.invokeOnce(ctx, "ConfigRemoveRequest", configRPCQuery{
		DataID:    dataID,
		Group:     group,
		Tenant:    c.options.Namespace,
		RequestID: strconv.FormatUint(c.next.Add(1), 10),
	}, true)
	if err != nil {
		return false, err
	}
	result, err := readConfigWriteStatus(response, "ConfigRemoveResponse")
	if err != nil {
		return false, err
	}
	if result.validSuccess() {
		return true, nil
	}
	return false, ErrConfigRequest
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
	if len(c.encryption) != 0 {
		budget, release, err := c.configCallContext(ctx)
		if err != nil {
			return false, err
		}
		defer release()
		ctx = budget
	}
	sealed, err := c.encryption.encode(ctx, ConfigScope{
		Namespace: c.options.Namespace,
		Group:     group,
		DataID:    dataID,
	}, content)
	if err != nil {
		return false, err
	}
	addition := map[string]string{"type": contentType}
	if sealed.EncryptedDataKey != "" {
		addition["encryptedDataKey"] = sealed.EncryptedDataKey
	}
	response, err := c.invokeOnce(ctx, "ConfigPublishRequest", configRPCPublish{
		configRPCQuery: configRPCQuery{
			DataID:    dataID,
			Group:     group,
			Tenant:    c.options.Namespace,
			RequestID: strconv.FormatUint(c.next.Add(1), 10),
		},
		Content:     sealed.Content,
		CASMD5:      expectedMD5,
		AdditionMap: addition,
	}, true)
	if err != nil {
		return false, err
	}
	result, err := readConfigWriteStatus(response, "ConfigPublishResponse")
	if err != nil {
		return false, err
	}
	if result.validSuccess() {
		return true, nil
	}
	switch *result.ErrorCode {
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

// readConfigWriteStatus 业务作用：统一确认匹配的完整写入回执，保留成功、业务拒绝与无有效回执的区别。
// 参数说明：
// - response：同次写入取得的原生回执。
// - kind：当前操作允许解释的回执类型。
// 返回：完整成功或失败状态；权限错误或协议不一致直接返回错误。
func readConfigWriteStatus(response *configRPCPayload, kind string) (configRPCPublishStatus, error) {
	var result configRPCPublishStatus
	if response.decode(kind, &result) != nil {
		return configRPCPublishStatus{}, errors.Join(ErrConfigWriteUnconfirmed, ErrConfigResponse)
	}
	if result.validSuccess() {
		return result, nil
	}
	if result.ResultCode == nil || *result.ResultCode == 200 || result.ErrorCode == nil ||
		result.Success == nil || *result.Success {
		return configRPCPublishStatus{}, errors.Join(ErrConfigWriteUnconfirmed, ErrConfigResponse)
	}
	if *result.ErrorCode == 401 || *result.ErrorCode == 403 {
		return configRPCPublishStatus{}, ErrAuthentication
	}
	return result, nil
}
