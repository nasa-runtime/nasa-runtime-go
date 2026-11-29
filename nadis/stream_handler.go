package nadis

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"time"
	"unicode/utf8"
)

// StreamTypedEvent 交付按当前来源识别的业务数据和可选对象透传。
type StreamTypedEvent[T any] struct {
	Stream      string
	ID          string
	Event       string
	Data        T
	Passthrough map[string]json.RawMessage
}

// TypedStreamHandler 业务作用：在调用业务前识别同源信封并解码目标类型。
// 参数说明：
// - handler：实际处理类型化消息的同步函数，须响应传入 context。
// 返回：同源信封只交付 data 与对象透传，其它合法 JSON 原样作为业务值解码，解码失败不进入业务。
func TypedStreamHandler[T any](handler func(context.Context, StreamTypedEvent[T]) error) StreamHandler {
	if handler == nil {
		return nil
	}
	return func(ctx context.Context, event StreamEvent) error {
		raw, passthrough, err := unwrapStreamEvent(event.Stream, event.Raw)
		if err != nil {
			return err
		}
		var data T
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) && !streamNullable(&data) {
			return newErr(KindCodec, "Stream 事件类型不接收 null")
		}
		if err := json.Unmarshal(raw, &data); err != nil {
			return newErr(KindCodec, "Stream 事件业务类型解码失败")
		}
		return handler(ctx, StreamTypedEvent[T]{
			Stream:      event.Stream,
			ID:          event.ID,
			Event:       event.Event,
			Data:        data,
			Passthrough: passthrough,
		})
	}
}

// unwrapStreamEvent 业务作用：按准确物理来源区分信封和业务裸 JSON，避免跨流同名事件剥离外层数据。
// 参数说明：
// - stream：当前原条目实际来源。
// - value：Redis 事件字段的 JSON 原始值。
// 返回：同源信封的 data（缺席为 null）及对象透传，非同源合法 JSON 返回原值。
func unwrapStreamEvent(stream string, value []byte) (json.RawMessage, map[string]json.RawMessage, error) {
	if !utf8.Valid(value) || !json.Valid(value) {
		return nil, nil, newErr(KindCodec, "Stream 事件不是有效 JSON")
	}
	raw := bytes.TrimSpace(value)
	if raw[0] != '{' {
		return raw, nil, nil
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, nil, newErr(KindCodec, "Stream 事件信封格式无效")
	}
	var topic string
	if err := json.Unmarshal(envelope["topic"], &topic); err != nil || topic != stream {
		return raw, nil, nil
	}
	data := envelope["data"]
	if len(data) == 0 {
		data = json.RawMessage("null")
	}
	var passthrough map[string]json.RawMessage
	value = bytes.TrimSpace(envelope["passthrough"])
	if len(value) > 0 && value[0] == '{' {
		if err := json.Unmarshal(value, &passthrough); err != nil {
			return nil, nil, newErr(KindCodec, "Stream 对象透传格式无效")
		}
	}
	return data, passthrough, nil
}

// streamNullable 业务作用：只将 null 交给能明确表示缺失或主动处理 JSON 的业务类型。
// 参数说明：
// - sample：待交付类型的零值地址，供类型能力检查。
// 返回：类型可表达 null 或有自定义 JSON 处理时为真。
func streamNullable[T any](sample *T) bool {
	if _, ok := any(sample).(json.Unmarshaler); ok {
		return true
	}
	switch reflect.TypeFor[T]().Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice:
		return true
	default:
		return false
	}
}

// dispatchStreamEvent 业务作用：在原消费准入内执行一项可协作取消的业务，并保留真实回调退出责任。
// 参数说明：
// - ctx：原订阅生命周期。
// - handler：实际匹配的事件业务。
// - event：已核对的原来源、条目及原始值。
// 返回：是否获得接纳以及是否在期限内正常结束。panic、Goexit、取消或错误均按当前字段失败。
func (s *StreamSubscription) dispatchStreamEvent(ctx context.Context, handler StreamHandler, event StreamEvent) (bool, bool) {
	s.mu.Lock()
	if s.progress.Closing || ctx.Err() != nil {
		s.mu.Unlock()
		return false, false
	}
	// 在停止门禁内记下本次责任。即使随后取消，原任务仍要等回调真正退出。
	s.progress.HandlerInProgress = true
	s.mu.Unlock()
	success := invokeStreamHandler(ctx, s.config.HandlerTimeout, handler, event)
	s.mu.Lock()
	if !success {
		s.progress.HandlerFailures++
	}
	s.progress.HandlerInProgress = false
	s.mu.Unlock()
	return true, success
}

// invokeStreamHandler 业务作用：隔离回调异常并传递限时 context，同时等待该物理调用栈返回。
// 参数说明：
// - parent：原订阅的停止信号。
// - timeout：回调协作完成期限，零表示未设单项期限。
// - handler：确切业务回调。
// - event：交付给业务的原条目字段。
// 返回：仅按时正常返回成功时为 true，超时仍需等真实退出，避免提前确认或开放下一次业务。
func invokeStreamHandler(parent context.Context, timeout time.Duration, handler StreamHandler, event StreamEvent) bool {
	ctx := parent
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(parent, timeout)
		defer cancel()
	}
	done := make(chan bool, 1)
	go func() {
		success := false
		defer func() {
			_ = recover()
			done <- success
		}()
		// 已过期的已接纳任务不进入业务，已经开始的回调由此调用栈实际结束。
		if ctx.Err() == nil {
			success = handler(ctx, event) == nil && ctx.Err() == nil
		}
	}()
	return <-done
}
