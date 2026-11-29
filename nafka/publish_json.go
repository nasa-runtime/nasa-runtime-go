package nafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"nasa/natelemetry"
)

var ErrPayloadEncoding = errors.New("Kafka payload could not be encoded")

// SubmitJSON 业务作用：在固定主题上发布有类型的 UTF-8 JSON，并由同一生产来源等待 Kafka 确认。
// 参数说明：
// - ctx：本次编码与准入前后的取消范围，接管后继续由生产方持有投递责任。
// - record：主题、事件、key、分区和业务头；Value 留空。
// - value：按 Go JSON 规则编码的业务值；nil 编码为 JSON 文本 null。
// 返回：已接管记录的收据；元数据、编码或准入失败时不进入原生队列。
func (p *Producer) SubmitJSON(ctx context.Context, record Record, value any) (*Receipt, error) {
	if err := p.validateEncodeDestination(ctx, record, ""); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil || !utf8.Valid(buf.Bytes()) {
		return nil, ErrPayloadEncoding
	}
	record.Value = bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	return p.Submit(ctx, record)
}

// SubmitJSON 业务作用：使用当前生产 lane 的限额和物理客户端发布 JSON。
// 参数说明：
// - ctx：本次编码与准入范围。
// - record：发布的元数据；Value 留空。
// - value：可编码的 JSON 业务值。
// 返回：该 lane 已接管的收据，或编码与准入错误。
func (l *ProducerLane) SubmitJSON(ctx context.Context, record Record, value any) (*Receipt, error) {
	if l == nil {
		return nil, ErrClosed
	}
	return l.producer.SubmitJSON(ctx, record, value)
}

// SubmitTombstone 业务作用：向明确 key 发布 Kafka 删除标记，通过真实收据确认该标记已写入。
// 参数说明：
// - ctx：本次准入范围。
// - record：删除事件的元数据，Key 必须显式给出，Value 必须为 nil。
// 返回：接管成功的收据；缺失 key 或提供正文时拒绝，成功回执不代表日志压缩已完成。
func (p *Producer) SubmitTombstone(ctx context.Context, record Record) (*Receipt, error) {
	if record.Key == nil || record.Value != nil {
		return nil, ErrRecord
	}
	return p.Submit(ctx, record)
}

// SubmitTombstone 业务作用：使用当前生产 lane 发布固定 key 的 Kafka 删除标记。
// 参数说明：
// - ctx：本次准入范围。
// - record：具有明确 Key 且 Value 为 nil 的删除事件元数据。
// 返回：该 lane 的删除标记收据，或元数据和准入错误。
func (l *ProducerLane) SubmitTombstone(ctx context.Context, record Record) (*Receipt, error) {
	if l == nil {
		return nil, ErrClosed
	}
	return l.producer.SubmitTombstone(ctx, record)
}

// validateEncodeDestination 业务作用：先核对业务目标，再交给类别编码，避免在无权写入的路由上调用业务编码器。
// 参数说明：
// - ctx：本次发布请求的准入范围。
// - record：编码前的发布元数据。
// - protocolMode：已经确定的协议模式，供发布前计入框架头部字节。
// 返回：本地目标和元数据符合要求时成功；正式队列准入仍由原发布入口复验。
func (p *Producer) validateEncodeDestination(ctx context.Context, record Record, protocolMode string) error {
	if p == nil || p.state == nil || p.Snapshot().Closing {
		return ErrClosed
	}
	if ctx == nil {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := p.state.topics[record.Topic]; !ok || record.Value != nil {
		return ErrRecord
	}
	parent, _ := natelemetry.FromContext(ctx)
	_, _, err := inspectRecord(record, protocolMode, p.state.config.MaxRecordBytes-producerTraceBytes(parent))
	return err
}
