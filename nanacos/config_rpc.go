package nanacos

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"nasa/nabase/httpclient"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// ErrConfigRPCClosed 表示当前 Nacos 控制流失效或已关闭，旧连接不再具备读取资格。
var ErrConfigRPCClosed = errors.New("nanacos: config RPC session is closed")

// ConfigRPCOptions 固定独占的 Nacos gRPC 地址、命名空间及客户端传输权限。
type ConfigRPCOptions struct {
	Address           string
	Namespace         string
	Group             string
	AppName           string
	ClientIP          string
	UserAgent         string
	Credentials       credentials.TransportCredentials
	AccessToken       func(context.Context) (string, error)
	Timeout           time.Duration
	EncryptionPlugins []ConfigEncryptionPlugin
}

// ConfigRPC 持有一个经过服务端确认的配置中心会话和它的双向控制流，使用后不可复制。
type ConfigRPC struct {
	conn       *grpc.ClientConn
	stream     grpc.ClientStream
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	ready      chan struct{}
	options    ConfigRPCOptions
	encryption configEncryptionPlugins
	next       atomic.Uint64
	subscriber atomic.Pointer[ConfigChangeSubscription]
}

type configRPCServerCheck struct {
	configRPCStatus
	ConnectionID              string `json:"connectionId"`
	SupportAbilityNegotiation bool   `json:"supportAbilityNegotiation"`
}

type configRPCSetup struct {
	ClientVersion string            `json:"clientVersion"`
	Tenant        string            `json:"tenant"`
	Labels        map[string]string `json:"labels"`
	AbilityTable  map[string]bool   `json:"abilityTable"`
}

type configRPCQuery struct {
	DataID    string `json:"dataId"`
	Group     string `json:"group"`
	Tenant    string `json:"tenant"`
	RequestID string `json:"requestId"`
}

// OpenConfigRPC 业务作用：验证实际 Nacos 节点和双向控制流，只在服务端确认注册后交付配置会话。
// 参数说明：
// - ctx：拥有整个会话的取消上下文，初始化另受 Timeout 限制。
// - options：确切 gRPC 地址、宿主传输凭据和配置作用域；缺省分组及命名空间沿用标准值。
// 返回：已经可用的配置会话；启动失败会关闭连接并等待已启动的控制任务退出。
func OpenConfigRPC(ctx context.Context, options ConfigRPCOptions) (*ConfigRPC, error) {
	if ctx == nil || !validConfigRPCOptions(&options) {
		return nil, ErrConfigClient
	}
	if cause := ctx.Err(); cause != nil {
		return nil, errors.Join(ErrConfigRequest, cause)
	}
	encryption, err := freezeConfigEncryption(options.EncryptionPlugins)
	if err != nil {
		return nil, err
	}
	options.EncryptionPlugins = nil
	options.Credentials = options.Credentials.Clone()
	conn, err := grpc.NewClient("passthrough:///"+options.Address,
		grpc.WithTransportCredentials(options.Credentials.Clone()),
		grpc.WithUserAgent(options.UserAgent),
		grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(configRPCBytes), grpc.MaxCallSendMsgSize(configRPCBytes)),
	)
	if err != nil {
		return nil, ErrConfigClient
	}
	lifetime, cancel := context.WithCancel(ctx)
	client := &ConfigRPC{
		conn:       conn,
		ctx:        lifetime,
		cancel:     cancel,
		done:       make(chan struct{}),
		ready:      make(chan struct{}),
		options:    options,
		encryption: encryption,
	}
	startup, end := context.WithTimeout(lifetime, options.Timeout)
	defer end()
	// 握手限定在启动预算内，成功后只保留宿主会话上下文控制实际连接寿命。
	stopStartup := context.AfterFunc(startup, cancel)
	err = client.open(startup)
	if !stopStartup() && err == nil {
		err = errors.Join(ErrConfigRequest, startup.Err())
	}
	if err == nil && lifetime.Err() != nil {
		err = errors.Join(ErrConfigRPCClosed, ctx.Err())
	}
	if err != nil {
		client.Close()
		return nil, err
	}
	return client, nil
}

// validConfigRPCOptions 业务作用：在创建网络连接前固定一个可直接到达的 gRPC 地址及有限请求选项。
// 参数说明：
// - options：宿主提供的配置，缺省值写入本次独占副本。
// 返回：所有地址、权限和容量设置通过时为 true，不解析 DNS 或访问凭据。
func validConfigRPCOptions(options *ConfigRPCOptions) bool {
	host, port, err := net.SplitHostPort(options.Address)
	portNumber, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || portNumber == 0 || !validConfigCoordinate(host, 253) ||
		strings.ContainsAny(host, "/?#@\\") || options.Credentials == nil {
		return false
	}
	if options.ClientIP != "" {
		if _, err := netip.ParseAddr(options.ClientIP); err != nil {
			return false
		}
	}
	options.Namespace = scopeDefault(options.Namespace, "public")
	options.Group = scopeDefault(options.Group, "DEFAULT_GROUP")
	options.AppName = scopeDefault(options.AppName, httpclient.DefaultUserAgent)
	options.UserAgent = scopeDefault(options.UserAgent, httpclient.DefaultUserAgent)
	if options.Timeout == 0 {
		options.Timeout = 10 * time.Second
	}
	return validName(options.Namespace, 128) && validConfigCoordinate(options.Group, 128) &&
		validConfigCoordinate(options.AppName, 128) && validConfigCoordinate(options.UserAgent, 256) &&
		options.Timeout > 0 && options.Timeout <= httpclient.MaxTimeout
}

// open 业务作用：从实际服务检查取得连接身份，再把同一传输的双向流登记为配置客户端。
// 参数说明：
// - startup：节点检查、流建立和远端注册确认共享的启动期限。
// 返回：现代节点已确认握手或兼容节点已通过注册后的真实健康检查；失败不授予配置操作权限。
func (c *ConfigRPC) open(startup context.Context) error {
	check, err := buildConfigRPCPayload("ServerCheckRequest", c.options.ClientIP, "", struct{}{})
	if err != nil {
		return err
	}
	response, err := callConfigRPC(startup, c.conn, check)
	if err != nil {
		return err
	}
	var server configRPCServerCheck
	if response.decode("ServerCheckResponse", &server) != nil || !server.validSuccess() || server.ConnectionID == "" {
		return ErrConfigResponse
	}
	stream, err := c.conn.NewStream(c.ctx, &grpc.StreamDesc{
		ClientStreams: true,
		ServerStreams: true,
	}, configRPCStream)
	if err != nil {
		return errors.Join(ErrConfigRequest, startup.Err())
	}
	setup, err := buildConfigRPCPayload("ConnectionSetupRequest", c.options.ClientIP, "", configRPCSetup{
		ClientVersion: c.options.UserAgent,
		Tenant:        c.options.Namespace,
		Labels: map[string]string{
			"source":  "sdk",
			"module":  "config",
			"appName": c.options.AppName,
		},
		AbilityTable: map[string]bool{},
	})
	if err != nil {
		return err
	}
	if err := stream.SendMsg(setup); err != nil {
		return errors.Join(ErrConfigRequest, startup.Err())
	}
	c.stream = stream
	go c.receiveControl()
	if !server.SupportAbilityNegotiation {
		return c.confirmLegacySetup(startup)
	}
	select {
	case <-c.ready:
		return startup.Err()
	case <-c.done:
		return ErrConfigRPCClosed
	case <-startup.Done():
		return errors.Join(ErrConfigRequest, startup.Err())
	}
}

// confirmLegacySetup 业务作用：兼容不推送设立回执的节点，用同连接的健康请求证明注册完成。
// 参数说明：
// - ctx：当前启动的总期限。
// 返回：仅已注册连接的健康回执可成功；短暂未登记允许有界等候，其它错误或取消立即返回。
func (c *ConfigRPC) confirmLegacySetup(ctx context.Context) error {
	request, err := buildConfigRPCPayload("HealthCheckRequest", c.options.ClientIP, "", struct{}{})
	if err != nil {
		return err
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		response, err := callConfigRPC(ctx, c.conn, request)
		if err != nil {
			return err
		}
		var status configRPCStatus
		if response.decode("HealthCheckResponse", &status) == nil && status.validSuccess() {
			return nil
		}
		if response.decode("ErrorResponse", &status) != nil || status.ErrorCode == nil || *status.ErrorCode != 301 {
			return ErrConfigResponse
		}
		select {
		case <-ctx.Done():
			return errors.Join(ErrConfigRequest, ctx.Err())
		case <-tick.C:
		}
	}
}

// receiveControl 业务作用：独占消费服务端控制流并维持连接责任，流丢失后立即撤销旧连接资格。
// 参数说明: 无。
// 返回：真实流退出后关闭物理连接并通知等待者。
func (c *ConfigRPC) receiveControl() {
	defer close(c.done)
	defer func() {
		if subscriber := c.subscriber.Swap(nil); subscriber != nil {
			subscriber.finish(ErrConfigRPCClosed)
		}
	}()
	defer c.conn.Close()
	defer c.cancel()
	ready := c.ready
	for {
		var message configRPCPayload
		if err := c.stream.RecvMsg(&message); err != nil {
			return
		}
		if message.Metadata == nil {
			continue
		}
		switch message.Metadata.Type {
		case "SetupAckRequest":
			if ready != nil && message.decode("SetupAckRequest", &struct{}{}) == nil {
				close(ready)
				ready = nil
			}
		case "ClientDetectionRequest":
			if err := c.ackControl(&message, "ClientDetectionResponse"); err != nil {
				return
			}
		case "ConfigChangeNotifyRequest":
			if err := c.receiveConfigChange(&message); err != nil {
				return
			}
		case "ConnectResetRequest":
			// 节点要求重连时必须撤销当前控制流，旧身份不得继续借给配置操作。
			_ = c.ackControl(&message, "ConnectResetResponse")
			return
		}
	}
}

// ackControl 业务作用：将探测或重置信号的确认关联到原服务端请求 ID。
// 参数说明：
// - message：已经由控制循环分类的服务端消息。
// - kind：由同一协议定义的确认类型。
// 返回：原流确认写入结果，缺少关联身份的消息拒绝。
func (c *ConfigRPC) ackControl(message *configRPCPayload, kind string) error {
	var request struct {
		RequestID string `json:"requestId"`
	}
	if err := message.decode(message.Metadata.Type, &request); err != nil || request.RequestID == "" {
		return ErrConfigResponse
	}
	ack, err := buildConfigRPCPayload(kind, c.options.ClientIP, "", map[string]any{
		"requestId":  request.RequestID,
		"resultCode": 200,
		"errorCode":  0,
		"success":    true,
	})
	if err != nil {
		return err
	}
	return c.stream.SendMsg(ack)
}

// Close 业务作用：撤回会话并等待独占控制流和实际连接退出。
// 参数说明: 无。
// 返回：关闭可重复执行，nil 或未建立的会话只释放已有资源。
func (c *ConfigRPC) Close() {
	if c == nil || c.cancel == nil {
		return
	}
	c.cancel()
	if c.stream == nil {
		_ = c.conn.Close()
		return
	}
	<-c.done
}

// Done 业务作用：向宿主报告控制流及其物理连接已经退出。
// 参数说明: 无。
// 返回：真实退出时关闭的通道；未初始化句柄返回 nil。
func (c *ConfigRPC) Done() <-chan struct{} {
	if c == nil {
		return nil
	}
	return c.done
}

// Reopen 业务作用：在原物理会话结束后，用同一冻结端点、权限及配置作用域建立独立会话。
// 参数说明：
// - ctx：替代会话建立及后续实际寿命。
// 返回：已经重新登记的会话；原连接未退出时拒绝，订阅由宿主用原引用重新登记。
func (c *ConfigRPC) Reopen(ctx context.Context) (*ConfigRPC, error) {
	if c == nil || c.done == nil {
		return nil, ErrConfigClient
	}
	select {
	case <-c.done:
	default:
		return nil, ErrConfigClient
	}
	// 只有原连接责任已退出才借用同一端点创建新身份，不把旧订阅当作仍有效。
	options := c.options
	options.EncryptionPlugins = c.encryption
	return OpenConfigRPC(ctx, options)
}

// FetchOptional 业务作用：通过已经登记的原生配置会话取得完整版本或确切缺席。
// 参数说明：
// - ctx：本次令牌与远端查询共享的取消和期限。
// - dataID：当前命名空间中的确切文档名。
// - group：原分组，留空时使用会话固定默认组。
// 返回：配置原文、版本及明确存在标志。注册丢失、权限错误和非缺席协议错误均不交付文档。
func (c *ConfigRPC) FetchOptional(ctx context.Context, dataID, group string) (ConfigDocument, bool, error) {
	if c == nil || c.conn == nil {
		return ConfigDocument{}, false, ErrConfigClient
	}
	group = scopeDefault(group, c.options.Group)
	if !validConfigCoordinate(dataID, 256) || !validConfigCoordinate(group, 128) {
		return ConfigDocument{}, false, ErrConfigReference
	}
	if len(c.encryption) != 0 {
		budget, release, err := c.configCallContext(ctx)
		if err != nil {
			return ConfigDocument{}, false, err
		}
		defer release()
		ctx = budget
	}
	result, err := c.invoke(ctx, "ConfigQueryRequest", configRPCQuery{
		DataID:    dataID,
		Group:     group,
		Tenant:    c.options.Namespace,
		RequestID: strconv.FormatUint(c.next.Add(1), 10),
	})
	if err != nil {
		return ConfigDocument{}, false, err
	}
	var data configDocumentResponse
	if result.decode("ConfigQueryResponse", &data) != nil {
		return ConfigDocument{}, false, ErrConfigResponse
	}
	if data.ErrorCode != nil && data.ResultCode != nil && *data.ResultCode != 200 && data.Success != nil && !*data.Success && data.Content == nil {
		switch *data.ErrorCode {
		case 300:
			// 只有原生查询确认文档缺席才交付空值，会话丢失和权限拒绝没有删除语义。
			return ConfigDocument{}, false, nil
		case 401, 403:
			return ConfigDocument{}, false, ErrAuthentication
		}
	}
	return confirmedConfigDocument(ctx, data, c.encryption, ConfigScope{
		Namespace: c.options.Namespace,
		Group:     group,
		DataID:    dataID,
	})
}

// invoke 业务作用：在会话仍持有控制权时执行一次受当前令牌约束的原生配置请求。
// 参数说明：
// - ctx：当前调用的取消和期限。
// - kind：固定 Nacos 请求类型。
// - body：固定作用域下的操作参数。
// 返回：已关联的原生回执；取消、会话失效或权限异常时返回稳定错误。
func (c *ConfigRPC) invoke(ctx context.Context, kind string, body any) (*configRPCPayload, error) {
	return c.invokeOnce(ctx, kind, body, false)
}

// invokeOnce 业务作用：在同一物理会话上单次提交操作，明确区分写入提交之前的错误和回执不确定。
// 参数说明：
// - ctx：令牌获取和本次请求的取消与期限。
// - kind：对应操作的固定 Nacos 消息类型。
// - body：已校验作用域的请求正文。
// - writing：是否涉及远端写入，若已开始传输则丢失回执必须保留结果不确定性。
// 返回：与本次请求关联的真实回执或稳定错误，不重发操作。
func (c *ConfigRPC) invokeOnce(ctx context.Context, kind string, body any, writing bool) (*configRPCPayload, error) {
	ctx, release, err := c.configCallContext(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	token, err := nacosAccessToken(ctx, c.options.AccessToken)
	if err != nil {
		return nil, err
	}
	if c.ctx.Err() != nil {
		return nil, ErrConfigRPCClosed
	}
	request, err := buildConfigRPCPayload(kind, c.options.ClientIP, token, body)
	if err != nil {
		return nil, err
	}
	response, err := callConfigRPC(ctx, c.conn, request)
	if c.ctx.Err() != nil {
		err = errors.Join(ErrConfigRPCClosed, err)
	}
	if err != nil {
		if writing {
			err = errors.Join(ErrConfigWriteUnconfirmed, err)
		}
		return nil, err
	}
	if response.Metadata.Type == "ErrorResponse" {
		var status configRPCStatus
		if response.decode("ErrorResponse", &status) != nil || status.ErrorCode == nil {
			if writing {
				return nil, errors.Join(ErrConfigWriteUnconfirmed, ErrConfigResponse)
			}
			return nil, ErrConfigResponse
		}
		switch *status.ErrorCode {
		case 401, 403:
			return nil, ErrAuthentication
		case 301:
			// 服务端已撤销本会话的注册资格，立即结束旧控制流以便宿主重新建连。
			c.cancel()
			return nil, ErrConfigRPCClosed
		default:
			return nil, ErrConfigRequest
		}
	}
	return response, nil
}

// configCallContext 业务作用：使获取令牌、插件动作及网络请求受相同的业务期限和原会话寿命约束。
// 参数说明：
// - ctx：当前宿主操作的真实取消和期限。
// 返回：可传递给同步子阶段的预算和释放动作；已取消或原会话失效时拒绝开始。
func (c *ConfigRPC) configCallContext(ctx context.Context) (context.Context, func(), error) {
	if ctx == nil {
		return nil, nil, ErrConfigRequest
	}
	if cause := ctx.Err(); cause != nil {
		return nil, nil, errors.Join(ErrConfigRequest, cause)
	}
	if c.ctx.Err() != nil {
		return nil, nil, ErrConfigRPCClosed
	}
	budget, cancel := context.WithTimeout(ctx, c.options.Timeout)
	stop := context.AfterFunc(c.ctx, cancel)
	return budget, func() {
		stop()
		cancel()
	}, nil
}

// validSuccess 业务作用：只根据完整的 Nacos 回执承认请求成功。
// 参数说明: 无。
// 返回：原结果码、错误码和成功标志均一致时为 true。
func (s configRPCStatus) validSuccess() bool {
	return s.ResultCode != nil && *s.ResultCode == 200 && s.ErrorCode != nil && *s.ErrorCode == 0 && s.Success != nil && *s.Success
}
