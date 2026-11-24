package nafka

import (
	"context"
	"reflect"

	proto "nasa/naws-proto"
)

// ProtocolEncoder 由采用 naws-proto 线路模式的业务类型实现。
type ProtocolEncoder interface {
	// Encode 业务作用：按已选定的模式生成本类型的 ProtocolBytes 正文。
	// 参数说明：
	// - mode：发布方选择并写入 Kafka 头部的固定模式。
	// 返回：编码正文或编码错误；不适用的模式应当拒绝。
	Encode(mode proto.Mode) ([]byte, error)
}

// SubmitProtocolBytes 业务作用：按固定 naws-proto 模式编码业务值，通过独占线路头提交实际 Kafka 记录。
// 参数说明：
// - ctx：本次编码前后的准入范围；已接管的实际投递独立于调用方。
// - record：记录的发布元数据，Value 留空。
// - mode：确切的 ProtocolBytes 模式。
// - value：支持该模式的业务编码器。
// 返回：独立投递收据，非法模式、编码错误或容量不足时拒绝接管。
func (p *Producer) SubmitProtocolBytes(ctx context.Context, record Record, mode proto.Mode, value ProtocolEncoder) (*Receipt, error) {
	modeName := wireModeName(mode)
	if modeName == "" {
		return nil, ErrPayloadFormat
	}
	if err := p.validateEncodeDestination(ctx, record, modeName); err != nil {
		return nil, err
	}
	encoder := reflect.ValueOf(value)
	if !encoder.IsValid() || encoder.Kind() == reflect.Pointer && encoder.IsNil() {
		return nil, ErrPayloadEncoding
	}
	body, err := value.Encode(mode)
	if err != nil {
		return nil, ErrPayloadEncoding
	}
	// 类型已声明 ProtocolBytes，零长度正文仍然是消息，不能交给 Kafka 当作删除标记。
	if body == nil {
		body = []byte{}
	}
	record.Value = body
	return p.submit(ctx, record, modeName)
}

// SubmitProtocolBytes 业务作用：使用该 lane 的物理客户端与限额发布明确的 ProtocolBytes 类型。
// 参数说明：
// - ctx：本次编码前后的准入范围。
// - record：发布元数据，Value 留空。
// - mode：业务选定的 naws-proto 线路模式。
// - value：支持所选模式的业务编码器。
// 返回：该 lane 的投递收据、编码错误或准入错误。
func (l *ProducerLane) SubmitProtocolBytes(ctx context.Context, record Record, mode proto.Mode, value ProtocolEncoder) (*Receipt, error) {
	if l == nil {
		return nil, ErrClosed
	}
	return l.producer.SubmitProtocolBytes(ctx, record, mode, value)
}
