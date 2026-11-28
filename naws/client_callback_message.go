package naws

import (
	"slices"

	proto "nasa/naws-proto"
)

// cloneClientCallbackMessage 业务作用：把当前出站消息的独立所有权交给一个实际事件处理器。
// 参数说明：
// - message：由读循环持有且仍供后续处理器投递的已解码信封。
// 返回：完整独立副本，保留线协议的空值、空列表、路由和 ACK 身份；修改或保留副本不会污染后续处理器。
func cloneClientCallbackMessage(message *proto.Message) *proto.Message {
	return &proto.Message{
		Events:     cloneClientCallbackFields(message.Events),
		FromUID:    cloneClientCallbackField(message.FromUID),
		FromClient: cloneClientCallbackField(message.FromClient),
		Routers:    cloneClientCallbackFields(message.Routers),
		Group:      cloneClientCallbackField(message.Group),
		UIDs:       cloneClientCallbackFields(message.UIDs),
		Excludes:   cloneClientCallbackFields(message.Excludes),
		Payload:    slices.Clone(message.Payload),
		AckID:      message.AckID,
	}
}

// cloneClientCallbackFields 业务作用：复制可空协议列表及其各个可变字段位置，保留原有顺序。
// 参数说明：
// - values：消息中的事件或路由列表，成员允许缺失。
// 返回：独立列表及成员，nil 列表与存在但无成员的列表保持区别。
func cloneClientCallbackFields(values []*string) []*string {
	if values == nil {
		return nil
	}
	result := make([]*string, len(values))
	for i, value := range values {
		result[i] = cloneClientCallbackField(value)
	}
	return result
}

// cloneClientCallbackField 业务作用：使处理器替换标量内容时不影响读循环所持有的原字段。
// 参数说明：
// - value：会话协议里可能缺失的原字符串字段。
// 返回：原值有独立可写位置；缺失时仍为 nil。
func cloneClientCallbackField(value *string) *string {
	if value == nil {
		return nil
	}
	result := *value
	return &result
}
