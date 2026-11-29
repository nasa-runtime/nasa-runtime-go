package nanacos

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"nasa/nabase"
	"nasa/nabase/httpclient"
)

const configQueryPath = "/v3/client/cs/config"

var (
	// ErrConfigClient 表示配置客户端缺少有效来源或作用域。
	ErrConfigClient = errors.New("nanacos: invalid config client")
	// ErrConfigReference 表示配置文档标识或分组无效。
	ErrConfigReference = errors.New("nanacos: invalid config reference")
	// ErrConfigMissing 表示权威配置应答确认原文档缺席。
	ErrConfigMissing = errors.New("nanacos: config document is absent")
	// ErrConfigRequest 表示没有取得完整配置读取回执。
	ErrConfigRequest = errors.New("nanacos: config request failed")
	// ErrConfigResponse 表示配置请求的协议应答无效。
	ErrConfigResponse = errors.New("nanacos: invalid config response")
	// ErrConfigEncrypted 表示远端配置需要同源解密材料。
	ErrConfigEncrypted = errors.New("nanacos: config document requires decryption")
)

// ConfigOptions 声明配置读取的固定来源、默认分组与令牌作用域。
type ConfigOptions struct {
	Endpoint          string
	Namespace         string
	Group             string
	UserAgent         *string
	AccessToken       func(context.Context) (string, error)
	Timeout           time.Duration
	EncryptionPlugins []ConfigEncryptionPlugin
}

// ConfigClient 从冻结的 Nacos 命名空间读取一份确切配置文档。
type ConfigClient struct {
	http        *httpclient.Client
	queryURL    string
	namespace   string
	group       string
	userAgent   *string
	accessToken func(context.Context) (string, error)
	timeout     time.Duration
	encryption  configEncryptionPlugins
}

// ConfigDocument 交付文档文本、服务端原版本与文档元数据；配置插件时正文可以是经验证的解密文本。
type ConfigDocument struct {
	Content      string
	MD5          string
	ContentType  string
	LastModified int64
	Beta         bool
}

type configDocumentResponse struct {
	ResultCode       *int    `json:"resultCode"`
	ErrorCode        *int    `json:"errorCode"`
	Success          *bool   `json:"success"`
	Content          *string `json:"content"`
	MD5              string  `json:"md5"`
	ContentType      string  `json:"contentType"`
	LastModified     int64   `json:"lastModified"`
	Beta             bool    `json:"beta"`
	EncryptedDataKey string  `json:"encryptedDataKey"`
}

// NewConfigClient 业务作用：为远端配置读取冻结端点、命名空间、默认分组和访问预算。
// 参数说明：
// - client：宿主持有的有界 HTTP 客户端，继续负责原连接生命周期。
// - options：Nacos 端点和可选配置作用域。空命名空间为 public，空分组为 DEFAULT_GROUP。
// 返回：通过本地校验的读取句柄。构造不发出访问请求，非法源或请求头拒绝。
func NewConfigClient(client *httpclient.Client, options ConfigOptions) (*ConfigClient, error) {
	endpoint, ok := nacosBaseEndpoint(options.Endpoint)
	if client == nil || !ok {
		return nil, ErrConfigClient
	}
	endpoint.Path += configQueryPath
	namespace := scopeDefault(options.Namespace, "public")
	group := scopeDefault(options.Group, "DEFAULT_GROUP")
	if options.Timeout == 0 {
		options.Timeout = 10 * time.Second
	}
	if !validName(namespace, 128) || !validConfigCoordinate(group, 128) ||
		options.Timeout < 0 || options.Timeout > httpclient.MaxTimeout {
		return nil, ErrConfigClient
	}
	encryption, err := freezeConfigEncryption(options.EncryptionPlugins)
	if err != nil {
		return nil, err
	}
	config := &ConfigClient{
		http:        client,
		queryURL:    endpoint.String(),
		namespace:   namespace,
		group:       group,
		accessToken: options.AccessToken,
		timeout:     options.Timeout,
		encryption:  encryption,
	}
	if options.UserAgent != nil {
		value := *options.UserAgent
		config.userAgent = &value
	}
	if _, err := httpclient.NewRequest(httpclient.RequestConfig{
		URL:      config.queryURL,
		External: true,
		Headers:  nacosHeaders(config.userAgent),
	}); err != nil {
		return nil, ErrConfigClient
	}
	return config, nil
}

// Fetch 业务作用：读取原命名空间和指定分组中必须存在的一份配置。
// 参数说明：
// - ctx：获取访问令牌和真实读取共享的期限。
// - dataID：确切配置文档标识。
// - group：确切分组，保持调用方原值。
// 返回：有效原文和摘要。明确缺席返回 ErrConfigMissing，其它无法确认的结果返回对应错误。
func (c *ConfigClient) Fetch(ctx context.Context, dataID, group string) (ConfigDocument, error) {
	document, found, err := c.FetchOptional(ctx, dataID, group)
	if err != nil {
		return ConfigDocument{}, err
	}
	if !found {
		return ConfigDocument{}, ErrConfigMissing
	}
	return document, nil
}

// FetchDefaultGroup 业务作用：按原客户端冻结的默认分组读取配置原文。
// 参数说明：
// - ctx：本次读取的取消及期限。
// - dataID：默认分组下的确切文档标识。
// 返回：必须存在的配置原文与摘要，缺席或调用失败均交付错误。
func (c *ConfigClient) FetchDefaultGroup(ctx context.Context, dataID string) (ConfigDocument, error) {
	if c == nil {
		return ConfigDocument{}, ErrConfigClient
	}
	return c.Fetch(ctx, dataID, c.group)
}

// FetchOptional 业务作用：读取一份配置并为导入方区分明确缺席与依赖故障。
// 参数说明：
// - ctx：本次共享的总预算。
// - dataID：当前命名空间内的原配置标识。
// - group：确切配置分组。
// 返回：原文、存在标志和对应失败。只有明确的 Nacos 文档缺席应答返回 false 与 nil。
func (c *ConfigClient) FetchOptional(ctx context.Context, dataID, group string) (ConfigDocument, bool, error) {
	if c == nil || c.http == nil {
		return ConfigDocument{}, false, ErrConfigClient
	}
	if !validConfigCoordinate(dataID, 256) || !validConfigCoordinate(group, 128) {
		return ConfigDocument{}, false, ErrConfigReference
	}
	if ctx == nil {
		return ConfigDocument{}, false, ErrConfigRequest
	}
	if err := ctx.Err(); err != nil {
		return ConfigDocument{}, false, errors.Join(ErrConfigRequest, err)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request := httpclient.RequestConfig{
		URL:      c.queryURL,
		External: true,
		Headers:  nacosHeaders(c.userAgent),
		Query: url.Values{
			"namespaceId": {c.namespace},
			"groupName":   {group},
			"dataId":      {dataID},
		},
	}
	if err := attachBearerToken(ctx, request.Headers, c.accessToken); err != nil {
		return ConfigDocument{}, false, err
	}
	prepared, err := httpclient.NewRequest(request)
	if err != nil {
		return ConfigDocument{}, false, ErrConfigRequest
	}
	response, sendErr := c.http.Do(ctx, prepared)
	return readConfigDocument(ctx, response, sendErr, c.encryption, ConfigScope{
		Namespace: c.namespace,
		Group:     group,
		DataID:    dataID,
	})
}

// validConfigCoordinate 业务作用：在访问令牌或网络之前筛掉非法配置文档和分组声明。
// 参数说明：
// - value：原标识。
// - maxBytes：当前字段允许的最大 UTF-8 字节数。
// 返回：确切非空有效文本为 true，外层空白和控制字符均拒绝。
func validConfigCoordinate(value string, maxBytes int) bool {
	return len(value) > 0 && len(value) <= maxBytes && utf8.ValidString(value) &&
		value == strings.TrimSpace(value) && strings.IndexFunc(value, unicode.IsControl) < 0
}

// readConfigDocument 业务作用：按原 Nacos 协议回执决定文档是否存在，完整交付原正文与版本证据。
// 参数说明：
// - ctx：读取开始时冻结的总预算。
// - response：HTTP 客户端确认的原响应。
// - callErr：同一发送、读取和关闭的结果。
// - plugins：宿主冻结的解密插件目录。
// - scope：原请求的完整配置身份。
// 返回：已赋料的原文、明确缺席或固定的鉴权、传输、协议与解密失败。
func readConfigDocument(ctx context.Context, response *httpclient.Response, callErr error, plugins configEncryptionPlugins, scope ConfigScope) (ConfigDocument, bool, error) {
	if cause := ctx.Err(); cause != nil {
		return ConfigDocument{}, false, errors.Join(ErrConfigRequest, cause)
	}
	if callErr != nil {
		if errors.Is(callErr, context.DeadlineExceeded) {
			return ConfigDocument{}, false, errors.Join(ErrConfigRequest, context.DeadlineExceeded)
		}
		if response != nil && errors.Is(callErr, httpclient.ErrStatus) && !errors.Is(callErr, httpclient.ErrBodyClose) &&
			(response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
			return ConfigDocument{}, false, ErrAuthentication
		}
		return ConfigDocument{}, false, ErrConfigRequest
	}
	if response == nil || response.StatusCode != http.StatusOK {
		return ConfigDocument{}, false, ErrConfigResponse
	}
	body := bytes.TrimSpace(response.Body)
	var envelope nabase.BaseResponse[json.RawMessage]
	if len(body) == 0 || body[0] != '{' || json.Unmarshal(body, &envelope) != nil {
		return ConfigDocument{}, false, ErrConfigResponse
	}
	switch envelope.Code {
	case 20004:
		// 只有配置读取的精确业务缺席回执可让可选导入继续，HTTP 网关缺席不能改变应用配置。
		if envelope.Data != nil {
			return ConfigDocument{}, false, ErrConfigResponse
		}
		return ConfigDocument{}, false, nil
	case 10001:
		return ConfigDocument{}, false, ErrAuthentication
	case 0:
	default:
		return ConfigDocument{}, false, ErrConfigResponse
	}
	var data configDocumentResponse
	if envelope.Data == nil || json.Unmarshal(*envelope.Data, &data) != nil {
		return ConfigDocument{}, false, ErrConfigResponse
	}
	return confirmedConfigDocument(ctx, data, plugins, scope)
}

// confirmedConfigDocument 业务作用：在各传输取得有效回执后统一验证成功正文、摘要和解密资格。
// 参数说明：
// - ctx：当前读取及解密共享的取消和期限。
// - data：已经与本次配置操作对应的服务器响应字段。
// - plugins：宿主冻结的解密插件目录。
// - scope：当前同源文档身份。
// 返回：确认完整的原文及版本，摘要缺失、协议不完整或密文均拒绝交付。
func confirmedConfigDocument(ctx context.Context, data configDocumentResponse, plugins configEncryptionPlugins, scope ConfigScope) (ConfigDocument, bool, error) {
	if data.ResultCode == nil || *data.ResultCode != http.StatusOK || data.ErrorCode == nil || *data.ErrorCode != 0 ||
		data.Success == nil || !*data.Success || data.Content == nil || len(data.MD5) != 32 {
		return ConfigDocument{}, false, ErrConfigResponse
	}
	if _, err := hex.DecodeString(data.MD5); err != nil {
		return ConfigDocument{}, false, ErrConfigResponse
	}
	content, err := plugins.decode(ctx, scope, EncryptedConfig{
		Content:          *data.Content,
		EncryptedDataKey: data.EncryptedDataKey,
	})
	if err != nil {
		return ConfigDocument{}, false, err
	}
	return ConfigDocument{
		Content:      content,
		MD5:          data.MD5,
		ContentType:  data.ContentType,
		LastModified: data.LastModified,
		Beta:         data.Beta,
	}, true, nil
}
