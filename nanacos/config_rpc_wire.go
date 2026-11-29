package nanacos

import (
	"context"
	"encoding/json"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	configRPCUnary  = "/Request/request"
	configRPCStream = "/BiRequestStream/requestBiStream"
	configRPCBytes  = 4 << 20
)

type configRPCMetadata struct {
	Type     string            `protobuf:"bytes,3,opt,name=type,proto3"`
	Headers  map[string]string `protobuf:"bytes,7,rep,name=headers,proto3" protobuf_key:"bytes,1,opt,name=key" protobuf_val:"bytes,2,opt,name=value"`
	ClientIP string            `protobuf:"bytes,8,opt,name=clientIp,proto3"`
}

// Reset 业务作用：在协议解码复用元数据对象时清除原消息身份和请求头。
// 参数说明: 无。
// 返回：元数据归零，后续解码只能采用新收到的字段。
func (m *configRPCMetadata) Reset() {
	*m = configRPCMetadata{}
}

// String 业务作用：防止默认协议格式化泄露请求头或地址。
// 参数说明: 无。
// 返回：固定协议类型名。
func (*configRPCMetadata) String() string {
	return "NacosMetadata"
}

// ProtoMessage 业务作用：以 Protobuf 兼容接口向 gRPC 声明 Nacos 元数据字段。
// 参数说明: 无。
// 返回：标记协议类型，不执行传输。
func (*configRPCMetadata) ProtoMessage() {}

type configRPCPayload struct {
	Metadata *configRPCMetadata `protobuf:"bytes,2,opt,name=metadata,proto3"`
	Body     *anypb.Any         `protobuf:"bytes,3,opt,name=body,proto3"`
}

// Reset 业务作用：在协议解码复用载荷对象时解除对原消息及正文的引用。
// 参数说明: 无。
// 返回：载荷归零。
func (p *configRPCPayload) Reset() {
	*p = configRPCPayload{}
}

// String 业务作用：为协议载荷提供不展开原配置正文的格式化表示。
// 参数说明: 无。
// 返回：固定协议类型名。
func (*configRPCPayload) String() string {
	return "NacosPayload"
}

// ProtoMessage 业务作用：以 Protobuf 兼容接口向 gRPC 声明 Nacos 的外层载荷字段。
// 参数说明: 无。
// 返回：标记协议类型，不解释正文。
func (*configRPCPayload) ProtoMessage() {}

type configRPCStatus struct {
	ResultCode *int  `json:"resultCode"`
	ErrorCode  *int  `json:"errorCode"`
	Success    *bool `json:"success"`
}

// buildConfigRPCPayload 业务作用：按声明的消息类型封装 JSON 正文，将凭据放在 Nacos 协议请求头。
// 参数说明：
// - kind：当前操作的固定 Nacos 消息类型。
// - clientIP：同一会话冻结的客户端地址。
// - token：当前请求的可选访问令牌。
// - body：当前消息类型对应的有界正文。
// 返回：可由 gRPC Protobuf 编码的载荷；编码或容量无效时拒绝发送。
func buildConfigRPCPayload(kind, clientIP, token string, body any) (*configRPCPayload, error) {
	data, err := json.Marshal(body)
	if err != nil || len(data) > configRPCBytes {
		return nil, ErrConfigRequest
	}
	metadata := &configRPCMetadata{
		Type:     kind,
		ClientIP: clientIP,
	}
	if token != "" {
		metadata.Headers = map[string]string{"accessToken": token}
	}
	return &configRPCPayload{
		Metadata: metadata,
		Body:     &anypb.Any{Value: data},
	}, nil
}

// decode 业务作用：将收到的外层身份与请求对应后才解释配置或控制正文。
// 参数说明：
// - kind：本次允许解释的固定回执类型。
// - target：受调用方独占的预期正文结构。
// 返回：类型及正文结构相符时写入目标，否则返回协议错误。
func (p *configRPCPayload) decode(kind string, target any) error {
	if p == nil || p.Metadata == nil || p.Metadata.Type != kind || p.Body == nil ||
		len(p.Body.Value) == 0 || p.Body.Value[0] != '{' || json.Unmarshal(p.Body.Value, target) != nil {
		return ErrConfigResponse
	}
	return nil
}

// callConfigRPC 业务作用：沿已选择的物理连接发送单次配置或会话控制请求。
// 参数说明：
// - ctx：本次请求的取消和期限。
// - conn：当前会话的专用 gRPC 连接。
// - request：已冻结的同操作协议载荷。
// 返回：同次调用的完整回执；传输、取消或协议失败时不交付。
func callConfigRPC(ctx context.Context, conn *grpc.ClientConn, request *configRPCPayload) (*configRPCPayload, error) {
	var reply configRPCPayload
	err := conn.Invoke(ctx, configRPCUnary, request, &reply)
	if cause := ctx.Err(); cause != nil {
		return nil, errors.Join(ErrConfigRequest, cause)
	}
	if err != nil {
		return nil, ErrConfigRequest
	}
	if reply.Metadata == nil || reply.Metadata.Type == "" || reply.Body == nil {
		return nil, ErrConfigResponse
	}
	return &reply, nil
}
