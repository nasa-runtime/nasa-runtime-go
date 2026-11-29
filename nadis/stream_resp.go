package nadis

import (
	"bytes"
	"strconv"
	"unicode/utf8"
)

type streamRESP struct {
	data []byte
}

type streamRESPHeader struct {
	kind  byte
	value []byte
}

type streamServerError string

// Error 业务作用：向普通 Stream 调用者交付 Redis 的原确定拒绝。
// 参数说明：无。
// 返回：Redis 回复的错误码及说明。
func (e streamServerError) Error() string {
	return string(e)
}

// RedisError 业务作用：标识底层服务器已经明确返回的命令错误，供选路与确认责任复核。
// 参数说明：无。
// 返回：无。错误正文由 Error 读取。
func (e streamServerError) RedisError() {
}

// header 业务作用：从原 RESP 字节取出下一个完整头部，保留类型和行内容。
// 参数说明：无。
// 返回：类型、内容及是否完整；消费相应行，不把未知形状转换为合法回复。
func (r *streamRESP) header() (streamRESPHeader, bool) {
	line, rest, found := bytes.Cut(r.data, []byte("\r\n"))
	if !found || len(line) == 0 {
		return streamRESPHeader{}, false
	}
	r.data = rest
	return streamRESPHeader{
		kind:  line[0],
		value: line[1:],
	}, true
}

// length 业务作用：校验期望集合的实际元素数，供有界协议校验。
// 参数说明：
// - kind：期望的 RESP 集合类型。
// 返回：期望类型且数量为非负整数时成功。
func (h streamRESPHeader) length(kind byte) (int, bool) {
	count, err := strconv.Atoi(string(h.value))
	return count, h.kind == kind && err == nil && count >= 0
}

// absent 业务作用：仅识别 Redis 的真实空回复标记，供无消息和已删除 PEL 正文处理。
// 参数说明：无。
// 返回：RESP3 Null 或 RESP2 Null Bulk、Null Array 为 true。
func (h streamRESPHeader) absent() bool {
	return h.kind == '_' && len(h.value) == 0 ||
		(h.kind == '*' || h.kind == '$') && bytes.Equal(h.value, []byte("-1"))
}

// value 业务作用：提取合法 Redis 字符串并保留精确字节，避免损失事件正文。
// 参数说明：
// - header：已读取的字符串类型和长度头。
// 返回：Simple String 或 Bulk String 的原字节，格式错误则拒绝。
func (r *streamRESP) value(header streamRESPHeader) ([]byte, bool) {
	if header.kind == '+' {
		return header.value, true
	}
	n, valid := header.length('$')
	if !valid || len(r.data) < 2 || n > len(r.data)-2 || r.data[n] != '\r' || r.data[n+1] != '\n' {
		return nil, false
	}
	body := r.data[:n]
	r.data = r.data[n+2:]
	return body, true
}

// nextValue 业务作用：从顺序协议取出一个必须为字符串的字段，不把整数等其它类型强制转换为文字。
// 参数说明：无。
// 返回：原始字节和是否满足完整字符串格式。
func (r *streamRESP) nextValue() ([]byte, bool) {
	header, ok := r.header()
	if !ok {
		return nil, false
	}
	return r.value(header)
}

// parseStreamRead 业务作用：确认单来源的 Redis Stream 回执，保留字段顺序和重复项。
// 参数说明：
// - raw：未经 map 转换的完整 RESP2 或 RESP3 回复。
// - expected：实际命令指定的唯一来源。
// - cursor：原读取游标，具体身份时作为排他下界。
// - count：本次读取的最大条数。
// - history：允许历史 PEL 读取中的条目正文已经删除。
// 返回：全部来源、顺序、数量和字段完成检验后的记录。任一异常拒绝整批，不产生确认权。
func parseStreamRead(raw []byte, expected, cursor string, count int, history bool) ([]StreamEntry, error) {
	protocol := streamRESP{data: raw}
	top, ok := protocol.header()
	if !ok {
		return nil, newErr(KindCodec, "Stream 读取回复格式无效")
	}
	if top.kind == '-' && len(top.value) > 0 && len(protocol.data) == 0 {
		return nil, streamServerError(string(top.value))
	}
	if top.absent() && len(protocol.data) == 0 {
		return nil, nil
	}
	streams, ok := top.length(top.kind)
	if !ok || (top.kind != '*' && top.kind != '%') || streams > 1 {
		return nil, newErr(KindCodec, "Stream 读取回复须恰好匹配请求来源")
	}
	if streams == 0 {
		if len(protocol.data) == 0 {
			return nil, nil
		}
		return nil, newErr(KindCodec, "Stream 空回复包含额外来源")
	}
	if top.kind == '*' {
		header, ok := protocol.header()
		pair, array := header.length('*')
		if !ok || !array || pair != 2 {
			return nil, newErr(KindCodec, "Stream 回复的来源结构无效")
		}
	}
	source, ok := protocol.nextValue()
	if !ok || string(source) != expected {
		return nil, newErr(KindCodec, "Stream 回复与读取来源不一致")
	}
	head, ok := protocol.header()
	entries, array := head.length('*')
	if !ok || !array || entries > count {
		return nil, newErr(KindCodec, "Stream 回复超出请求条数或结构无效")
	}
	prevMillis, prevSeq, cursorOK := streamIDParts(cursor)
	if !cursorOK {
		prevMillis, _ = strconv.ParseUint(cursor, 10, 64)
		prevSeq = 0
	}
	result := make([]StreamEntry, 0, entries)
	for range entries {
		row, ok := protocol.header()
		pair, array := row.length('*')
		if !ok || !array || pair != 2 {
			return nil, newErr(KindCodec, "Stream 条目结构无效")
		}
		rawID, ok := protocol.nextValue()
		id := string(rawID)
		millis, seq, idOK := streamIDParts(id)
		if !ok || !idOK || millis < prevMillis || millis == prevMillis && seq <= prevSeq {
			return nil, newErr(KindCodec, "Stream 条目身份未严格递增")
		}
		fields, err := protocol.fields(history)
		if err != nil {
			return nil, err
		}
		result = append(result, StreamEntry{
			Stream: expected,
			ID:     id,
			Fields: fields,
		})
		prevMillis, prevSeq = millis, seq
	}
	if len(protocol.data) != 0 {
		return nil, newErr(KindCodec, "Stream 读取回复包含未解释的内容")
	}
	return result, nil
}

// fields 业务作用：按协议读取事件名与字节正文，只让历史 PEL 的已删除记录保留空字段。
// 参数说明：
// - history：当前命令是否显式重读消费者的历史待确认记录。
// 返回：有序事件字段。正常条目必须含非空且成对的字段数组。
func (r *streamRESP) fields(history bool) ([]StreamField, error) {
	head, ok := r.header()
	if ok && history && head.absent() {
		return nil, nil
	}
	size, array := head.length('*')
	if !ok || !array || size == 0 || size%2 != 0 || size > len(r.data)/3 {
		return nil, newErr(KindCodec, "Stream 条目需要完整事件字段")
	}
	fields := make([]StreamField, 0, size/2)
	for index := 0; index < size; index += 2 {
		event, eventOK := r.nextValue()
		body, bodyOK := r.nextValue()
		if !eventOK || !utf8.Valid(event) || !bodyOK {
			return nil, newErr(KindCodec, "Stream 事件字段或原始正文无效")
		}
		fields = append(fields, StreamField{
			Event: string(event),
			Raw:   bytes.Clone(body),
		})
	}
	return fields, nil
}
