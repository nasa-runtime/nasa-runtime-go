package nafka

import (
	"errors"
	"slices"

	proto "nasa/naws-proto"
)

var (
	ErrPayloadDecoding = errors.New("Kafka payload could not be decoded")
	ErrTombstone       = errors.New("Kafka value is a deletion marker")
)

// DecodeProtocolBytes 业务作用：用业务固定的 ProtocolBytes 模式解码 Kafka 正文，隔离原始记录和业务解码器。
// 参数说明：
// - route：从当前记录解析的线路声明。
// - body：Kafka 原始 value，nil 表示删除标记。
// - mode：该业务路由固定的 naws-proto 模式。
// - decode：按业务类型解码的函数，接收独立正文。
// 返回：成功时返回完整值；模式不符、删除标记或解码失败返回分类错误和零值，错误不包含正文。
func DecodeProtocolBytes[T any](route WireRoute, body []byte, mode proto.Mode, decode func(proto.Mode, []byte) (T, error)) (T, error) {
	var zero T
	if err := route.Validate(PayloadFormat{Kind: PayloadProtocolBytes, Mode: mode}); err != nil {
		return zero, err
	}
	if body == nil {
		return zero, ErrTombstone
	}
	if decode == nil {
		return zero, ErrPayloadDecoding
	}
	// 解码器可以改变 Go 字节切片；原 Kafka 正文仍须可供后续失败处理完整使用。
	value, err := decode(mode, slices.Clone(body))
	if err != nil {
		return zero, ErrPayloadDecoding
	}
	return value, nil
}
