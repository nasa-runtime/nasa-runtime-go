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

type streamPosition struct {
	millis   uint64
	sequence uint64
}

type streamEntryList struct {
	stream         string
	count          int
	lower          streamPosition
	history        bool
	proxy          bool
	anonymousEmpty bool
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

// parseStreamRead 业务作用：确认单来源的 Redis Stream 回执，保留字段顺序和重复项。
// 参数说明：
// - raw：未经 map 转换的完整 RESP2 或 RESP3 回复。
// - expected：实际命令指定的唯一来源。
// - cursor：原读取游标，具体身份时作为排他下界。
// - count：本次读取的最大条数。
// - history：允许历史 PEL 读取中的条目正文已经删除。
// 返回：全部来源、顺序、数量和字段完成检验后的记录。任一异常拒绝整批，不产生确认权。
func parseStreamRead(raw []byte, expected, cursor string, count int, history bool) ([]StreamEntry, error) {
	return parseStreamReadFields(raw, expected, cursor, count, history, false)
}

// parseStreamReadFields 业务作用：以普通事件字段或 Proxy 原始字段规则校验整批单来源读取。
// 参数说明：
// - raw：Redis 完整的原始响应。
// - expected：命令绑定的唯一流。
// - cursor：排他下界或协议游标。
// - count：当前条数上限。
// - history：是否允许历史 PEL 的空正文。
// - proxy：是否使用 Proxy 的原始二进制字段与 Bulk String 线路。
// 返回：整批已复验的有序记录，原形状不符时拒绝交付。
func parseStreamReadFields(raw []byte, expected, cursor string, count int, history, proxy bool) ([]StreamEntry, error) {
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
	source, ok := protocol.nextField(proxy)
	if !ok || string(source) != expected {
		return nil, newErr(KindCodec, "Stream 回复与读取来源不一致")
	}
	lower, cursorOK := parseStreamPosition(cursor)
	if !cursorOK {
		millis, _ := strconv.ParseUint(cursor, 10, 64)
		lower = streamPosition{millis: millis}
	}
	result, err := protocol.entries(streamEntryList{
		stream:  expected,
		count:   count,
		lower:   lower,
		history: history,
		proxy:   proxy,
	})
	if err != nil {
		return nil, err
	}
	if len(protocol.data) != 0 {
		return nil, newErr(KindCodec, "Stream 读取回复包含未解释的内容")
	}
	return result, nil
}

// entries 业务作用：复用普通读取、Proxy 读取和回收的完整条目结构与身份复验。
// 参数说明：
// - contract：实际来源、容量、排他下界及允许的协议例外。
// 返回：有序原始条目，历史正文缺失及匿名回收占位仅由对应调用启用。
func (r *streamRESP) entries(contract streamEntryList) ([]StreamEntry, error) {
	head, ok := r.header()
	entries, array := head.length('*')
	if !ok || !array || entries > contract.count {
		return nil, newErr(KindCodec, "Stream 回复超出请求条数或结构无效")
	}
	previous := contract.lower
	result := make([]StreamEntry, 0, entries)
	for range entries {
		row, ok := r.header()
		if ok && contract.anonymousEmpty && row.absent() {
			continue
		}
		pair, array := row.length('*')
		if !ok || !array || pair != 2 {
			return nil, newErr(KindCodec, "Stream 条目结构无效")
		}
		rawID, ok := r.nextField(contract.proxy)
		id := string(rawID)
		position, idOK := parseStreamPosition(id)
		if !ok || !idOK || !previous.before(position) {
			return nil, newErr(KindCodec, "Stream 条目身份未严格递增")
		}
		fields, err := r.fields(contract.history, contract.proxy)
		if err != nil {
			return nil, err
		}
		result = append(result, StreamEntry{
			Stream: contract.stream,
			ID:     id,
			Fields: fields,
		})
		previous = position
	}
	return result, nil
}

// parseStreamPosition 业务作用：提取用于校验物理读取区间的完整 Redis 坐标。
// 参数说明：
// - id：实际条目或扫描游标。
// 返回：毫秒、序号和完整格式是否成立。
func parseStreamPosition(id string) (streamPosition, bool) {
	millis, sequence, ok := streamIDParts(id)
	return streamPosition{
		millis:   millis,
		sequence: sequence,
	}, ok
}

// before 业务作用：按 Redis 条目的数值顺序比较两个完整位置。
// 参数说明：
// - other：需要比较的另一个完整条目位置。
// 返回：当前是严格较早的位置时为真。
func (p streamPosition) before(other streamPosition) bool {
	return p.millis < other.millis || p.millis == other.millis && p.sequence < other.sequence
}

// fields 业务作用：按协议读取事件名与字节正文，只让历史 PEL 的已删除记录保留空字段。
// 参数说明：
// - history：当前命令是否显式重读消费者的历史待确认记录。
// - proxy：是否使用 Proxy 的原始二进制字段名及 Bulk String 规则。
// 返回：有序事件字段。正常条目必须含非空且成对的字段数组。
func (r *streamRESP) fields(history, proxy bool) ([]StreamField, error) {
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
		event, eventOK := r.nextField(proxy)
		body, bodyOK := r.nextField(proxy)
		if !eventOK || !proxy && !utf8.Valid(event) || !bodyOK {
			return nil, newErr(KindCodec, "Stream 事件字段或原始正文无效")
		}
		fields = append(fields, StreamField{
			Event: string(event),
			Raw:   bytes.Clone(body),
		})
	}
	return fields, nil
}

// nextField 业务作用：保留字段的 Redis 原类型，Proxy 只认可实际的二进制字符串回复。
// 参数说明：
// - bulkOnly：为真时只接收 Bulk String。
// 返回：字段的原始字节和是否满足要求的物理类型。
func (r *streamRESP) nextField(bulkOnly bool) ([]byte, bool) {
	header, ok := r.header()
	if !ok || bulkOnly && header.kind != '$' {
		return nil, false
	}
	return r.value(header)
}
