package naws_proto

import (
	"encoding/base64"
	"strconv"
)

type schemaJSONWriter struct {
	body    []byte
	maximum int
}

// reserve 业务作用：在任何实际 JSON 写入前验证剩余字节并限制新缓冲的分配。
// 参数说明：
// - size：下一段要写入的完整字节数。
// 返回：空间可用时成功；超限不为该段扩大缓冲。
func (w *schemaJSONWriter) reserve(size int) error {
	if size > w.maximum-len(w.body) {
		return ErrLengthExceeds
	}
	required := len(w.body) + size
	if required > cap(w.body) {
		// 扩容始终保留逻辑上限，避免为一次接近限制的追加预留更多编码正文。
		next := make([]byte, len(w.body), min(w.maximum, max(required, 2*cap(w.body))))
		copy(next, w.body)
		w.body = next
	}
	return nil
}

// writeToken 业务作用：逐段写入 JSON 的原生词法和分隔符。
// 参数说明：
// - token：类型转换或结构验证确认的原词法片段。
// 返回：整段写入或容量拒绝。
func (w *schemaJSONWriter) writeToken(token string) error {
	if err := w.reserve(len(token)); err != nil {
		return err
	}
	w.body = append(w.body, token...)
	return nil
}

// writeValue 业务作用：从已验证的类型视图流式写出 JSON，不复制尚未获得输出额度的大正文。
// 参数说明：
// - value：来自编译字段或容器的内部 JSON 表示。
// 返回：递归写入完整片段；任何失败使公开入口不交付输出。
func (w *schemaJSONWriter) writeValue(value any) error {
	switch typed := value.(type) {
	case nil:
		return w.writeToken("null")
	case bool:
		if typed {
			return w.writeToken("true")
		}
		return w.writeToken("false")
	case int64:
		return w.writeInteger(typed)
	case schemaJSONFloatToken:
		return w.writeToken(string(typed))
	case string:
		return w.writeString(typed)
	case SchemaBytesValue:
		return w.writeByteArray(typed)
	case schemaJSONBase64Value:
		return w.writeBase64(typed)
	case []any:
		return w.writeArray(typed)
	case []schemaJSONMember:
		return w.writeObject(typed)
	default:
		return ErrSchemaValue
	}
}

// writeObject 业务作用：按已确定的稳定字段次序写出有界 JSON 对象。
// 参数说明：
// - members：已通过 schema 验证的字段。
// 返回：完整对象片段；容量用尽时结束当前公开操作。
func (w *schemaJSONWriter) writeObject(members []schemaJSONMember) error {
	if err := w.writeToken("{"); err != nil {
		return err
	}
	for i, member := range members {
		if i != 0 {
			if err := w.writeToken(","); err != nil {
				return err
			}
		}
		if err := w.writeString(member.name); err != nil {
			return err
		}
		if err := w.writeToken(":"); err != nil {
			return err
		}
		if err := w.writeValue(member.value); err != nil {
			return err
		}
	}
	return w.writeToken("}")
}

// writeArray 业务作用：保留原有顺序及空元素，使用同一个输出容量。
// 参数说明：
// - values：已经过类型、列表条数与可空性检查的成员。
// 返回：完整数组片段或容量错误。
func (w *schemaJSONWriter) writeArray(values []any) error {
	if err := w.writeToken("["); err != nil {
		return err
	}
	for i, value := range values {
		if i != 0 {
			if err := w.writeToken(","); err != nil {
				return err
			}
		}
		if err := w.writeValue(value); err != nil {
			return err
		}
	}
	return w.writeToken("]")
}

// writeByteArray 业务作用：按 Java 有符号十进制表示直接字节字段，避免建立逐字节节点副本。
// 参数说明：
// - values：当前字段已通过原始字节控制的正文。
// 返回：完整数组或容量错误。
func (w *schemaJSONWriter) writeByteArray(values SchemaBytesValue) error {
	if err := w.writeToken("["); err != nil {
		return err
	}
	for i, value := range values {
		if i != 0 {
			if err := w.writeToken(","); err != nil {
				return err
			}
		}
		if err := w.writeInteger(int64(int8(value))); err != nil {
			return err
		}
	}
	return w.writeToken("]")
}

// writeInteger 业务作用：以十进制原整数输出，不经过浮点转换或分配大中间文本。
// 参数说明：
// - value：已经核对其原宽度的 i64。
// 返回：整数片段已输出或容量拒绝。
func (w *schemaJSONWriter) writeInteger(value int64) error {
	var storage [24]byte
	token := strconv.AppendInt(storage[:0], value, 10)
	if err := w.reserve(len(token)); err != nil {
		return err
	}
	w.body = append(w.body, token...)
	return nil
}

// writeBase64 业务作用：在写出集合字节成员前预检包括填充和引号的精确长度。
// 参数说明：
// - value：已经受到原始成员字节预算的内容。
// 返回：完整规范 Base64 字符串或容量拒绝。
func (w *schemaJSONWriter) writeBase64(value schemaJSONBase64Value) error {
	if err := w.reserve(base64.StdEncoding.EncodedLen(len(value)) + 2); err != nil {
		return err
	}
	w.body = append(w.body, '"')
	w.body = base64.StdEncoding.AppendEncode(w.body, value)
	w.body = append(w.body, '"')
	return nil
}

// writeString 业务作用：按标准 JSON 转义合法 UTF-8 的字段和字符串，逐片核对输出膨胀。
// 参数说明：
// - value：已经校验 UTF-8 的配置名称或业务正文。
// 返回：完整引号与转义后的字符串；超过预算时不交付部分结果。
func (w *schemaJSONWriter) writeString(value string) error {
	if err := w.writeToken("\""); err != nil {
		return err
	}
	start := 0
	for i := 0; i < len(value); i++ {
		current := value[i]
		if current >= 32 && current != '"' && current != '\\' {
			continue
		}
		if err := w.writeToken(value[start:i]); err != nil {
			return err
		}
		if err := w.writeEscape(current); err != nil {
			return err
		}
		start = i + 1
	}
	if err := w.writeToken(value[start:]); err != nil {
		return err
	}
	return w.writeToken("\"")
}

// writeEscape 业务作用：将需转义的原控制字符或引号输出为合法 JSON 片段。
// 参数说明：
// - value：已确定需要转义的单字节字符。
// 返回：完整转义片段或容量拒绝。
func (w *schemaJSONWriter) writeEscape(value byte) error {
	switch value {
	case '"':
		return w.writeToken("\\\"")
	case '\\':
		return w.writeToken("\\\\")
	case '\b':
		return w.writeToken("\\b")
	case '\f':
		return w.writeToken("\\f")
	case '\n':
		return w.writeToken("\\n")
	case '\r':
		return w.writeToken("\\r")
	case '\t':
		return w.writeToken("\\t")
	default:
		const hex = "0123456789abcdef"
		token := [6]byte{'\\', 'u', '0', '0', hex[value>>4], hex[value&15]}
		return w.writeToken(string(token[:]))
	}
}
