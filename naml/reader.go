package naml

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
)

// DecodeReader 业务作用：在来源预算内读取完整 JSON，再执行同一严格文档解码。
// 参数说明：
// - ctx：读取前后及解码边界的取消和期限，不能强行打断 source 的阻塞 Read。
// - source：宿主提供的来源，调用期间不能被其它读取者并发消费，关闭责任仍属宿主。
// 返回：完整文档或脱敏错误；失败可能已消费部分来源，不回退或自动重试，不关闭 source。
func (d *JSONDecoder) DecodeReader(ctx context.Context, source io.Reader) (*ParsedDocument, error) {
	if d == nil || d.options.SourceBytes <= 0 || d.options.ReadCalls <= 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	body, calls, err := d.readSource(ctx, source, d.options)
	if err != nil {
		return nil, err
	}
	document, err := d.Decode(ctx, body)
	if document != nil {
		document.report.SourceReads = calls
	}
	return document, err
}

// DecodeReader 业务作用：在来源预算内读取完整 YAML，再执行流式结构裁决。
// 参数说明：
// - ctx：读取和解析边界的取消与期限，不创建用于逃离阻塞 I/O 的后台 goroutine。
// - source：宿主独占借出的读取入口，方法不取得它的关闭权。
// 返回：完整文档或脱敏错误；超限和失败不返回部分文档，已消费字节不能自动撤销。
func (d *YAMLDecoder) DecodeReader(ctx context.Context, source io.Reader) (*ParsedDocument, error) {
	if d == nil || d.base == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	body, calls, err := d.base.readSource(ctx, source, d.base.options)
	if err != nil {
		return nil, err
	}
	document, err := d.Decode(ctx, body)
	if document != nil {
		document.report.SourceReads = calls
	}
	return document, err
}

// readSource 业务作用：观察真实来源读取的独立阶段，不把解析失败与传输健康混为同一次故障。
// 参数说明：
// - ctx：本次调用取消与期限。
// - source：宿主提供的读取者，不输出其格式化值。
// - options：本次可用来源及读取次数预算，不修改共享解码器策略。
// 返回：完整字节与真实调用数；原始 panic/Goexit 保持语义，终态事件结束前仍由当前调用负责。
func (d *JSONDecoder) readSource(ctx context.Context, source io.Reader, options DecodeOptions) (body []byte, calls int, err error) {
	returned := false
	defer func() {
		d.observeRead(calls, len(body), err, !returned)
	}()
	body, err = readBoundedSource(ctx, source, options, &calls)
	returned = true
	return body, calls, err
}

// readBoundedSource 业务作用：限制原文分配、调用次数和连续无进展读取，保留阻塞 I/O 的真实责任。
// 参数说明：
// - ctx：每次实际 Read 前后复验的上下文。
// - source：不取得关闭权的宿主读取者。
// - options：已冻结的正来源容量和调用次数上限。
// - calls：每次进入 Read 前递增的责任计数，包括未正常返回的调用。
// 返回：只有明确 EOF 才交付正文；原始 I/O 错误、非法 Reader 返回和100次无进展均为 Unreadable。
func readBoundedSource(ctx context.Context, source io.Reader, options DecodeOptions, calls *int) ([]byte, error) {
	if ctx == nil || source == nil || nilReader(source) {
		return nil, &ConfigError{kind: Invalid}
	}
	size := 32 << 10
	if options.SourceBytes < size {
		size = options.SourceBytes + 1
	}
	scratch := make([]byte, size)
	var body []byte
	empty := 0
	for {
		// 撤销后不启动新的外部读取；已经进入的同步 Read 必须实际返回后才能交还责任。
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if *calls >= options.ReadCalls {
			return nil, &ConfigError{kind: Limit}
		}
		remaining := options.SourceBytes - len(body)
		amount := len(scratch)
		if remaining < amount {
			// 额外一字节只用于判定超限，绝不加入候选；避免容量加一在 int 上界溢出。
			amount = remaining + 1
		}
		*calls++
		n, readErr := source.Read(scratch[:amount])
		if n < 0 || n > amount {
			return nil, &ConfigError{kind: Unreadable}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if n > remaining {
			return nil, &ConfigError{kind: Limit}
		}
		if readErr != nil && readErr != io.EOF {
			return nil, &ConfigError{kind: Unreadable}
		}
		if n > 0 {
			empty = 0
			body = appendSourceBytes(body, scratch[:n], options.SourceBytes)
		} else {
			empty++
		}
		if readErr == io.EOF {
			return body, nil
		}
		if empty >= 100 {
			return nil, &ConfigError{kind: Unreadable}
		}
	}
}

// nilReader 业务作用：拒绝接口内的 nil 引用，避免把缺失来源交给任意 Read 方法执行。
// 参数说明：
// - source：已确认接口本身非 nil 的读取入口。
// 返回：指针、切片、映射、函数或通道型读取者的 nil 值为 true。
func nilReader(source io.Reader) bool {
	value := reflect.ValueOf(source)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// appendSourceBytes 业务作用：扩容时也遵守来源容量，避免普通 append 的预留空间越过声明上限。
// 参数说明：
// - body：已保留的来源前缀。
// - next：已通过剩余容量校验的新字节。
// - limit：固定来源容量。
// 返回：包含新字节的独立缓冲，容量不大于 limit；不支持未经预算校验的调用。
func appendSourceBytes(body, next []byte, limit int) []byte {
	required := len(body) + len(next)
	if required > cap(body) {
		capacity := cap(body)
		if capacity > limit-capacity {
			capacity = limit
		} else {
			capacity *= 2
		}
		if capacity < required {
			capacity = required
		}
		grown := make([]byte, len(body), capacity)
		copy(grown, body)
		body = grown
	}
	return append(body, next...)
}

// observeRead 业务作用：按固定来源记录读取完成、取消、容量与失败，不展开 Reader 或底层错误正文。
// 参数说明：
// - calls：已经进入的真实 Read 次数。
// - size：成功完整读取的字节数，失败时不把该值作为已消费字节承诺。
// - err：正常返回的读取结果。
// - exited：读取因 panic 或 Goexit 未正常返回。
// 返回：完整读取及取消 INFO、容量/期限 WARN、其它失败 ERROR；所有日志无控制锁，保留当前调用责任。
func (d *JSONDecoder) observeRead(calls, size int, err error, exited bool) {
	if err == nil && !exited {
		for index := range d.readFaults {
			if decision := d.readFaults[index].Recovery(); decision.Emit {
				configLogger.Info("configuration source observed readable", "owner_id", d.id, "operation", "source_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		configLogger.Info("configuration source read", "owner_id", d.id, "operation", "source_complete", "format", d.format, "source_bytes", size, "read_calls", calls)
		return
	}
	index, reason, level := 2, "unreadable", slog.LevelError
	var configured *ConfigError
	switch {
	case exited:
		index, reason = 5, "reader_exited"
	case errors.Is(err, context.Canceled):
		index, reason, level = 3, "canceled", slog.LevelInfo
	case errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 4, "deadline_exceeded", slog.LevelWarn
	case errors.As(err, &configured):
		switch configured.kind {
		case Invalid:
			index, reason = 0, "invalid"
		case Limit:
			index, reason, level = 1, "limit", slog.LevelWarn
		}
	}
	if decision := d.readFaults[index].Failure(); decision.Emit {
		configLogger.Log(context.Background(), level, "configuration source rejected", "owner_id", d.id, "operation", "source_reject", "format", d.format, "reason", reason, "read_calls", calls, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
