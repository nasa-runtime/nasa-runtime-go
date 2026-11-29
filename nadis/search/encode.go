package search

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"
	"strings"
)

// toJSONOmitNull 编码供 RedisJSON 共享的文档。
//
// 业务作用：按共享文档规则去除对象内的空成员，保留数组位置和数字文本。
// 参数说明:
//   - doc：需要写入 RedisJSON 的业务文档。
//
// 返回：成功返回保留零值、数组 null 元素和原数字文本的 JSON；编码失败返回 Codec 错误。
func toJSONOmitNull(doc any) ([]byte, error) {
	value, err := jsonValueOmitNull(doc)
	if err != nil {
		return nil, err
	}
	return marshalJSONDocument(value)
}

// jsonValueOmitNull 保留一次编码得到的文档值，供落盘前核对和最终序列化共同使用。
//
// 业务作用：以共享空值规则整理原始编码正文。
// 参数说明:
//   - doc：需要写入 RedisJSON 的业务文档。
//
// 返回：成功返回去除对象空成员后的 JSON 值，数字仍为 json.Number；编码或解码失败返回 Codec 错误。
func jsonValueOmitNull(doc any) (any, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, codecErr("JSON 序列化失败: %v", err)
	}
	var v any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	// 数值必须沿用编码后的文本，避免相邻大整数在写入 Redis 前被归并。
	decoder.UseNumber()
	if err := decoder.Decode(&v); err != nil {
		return nil, codecErr("JSON 反解失败: %v", err)
	}
	return stripNulls(v), nil
}

// marshalJSONDocument 把已经整理过的文档值转换成 RedisJSON 参数。
//
// 业务作用：在写入前完成最终编码，由调用方处理编码失败。
// 参数说明:
//   - value：已应用业务空值和身份规则的 JSON 值。
//
// 返回：成功返回可发送的 JSON 正文，失败返回 Codec 错误。
func marshalJSONDocument(value any) ([]byte, error) {
	out, err := json.Marshal(value)
	if err != nil {
		return nil, codecErr("JSON 重新序列化失败: %v", err)
	}
	return out, nil
}

// stripNulls 递归剔除 JSON 对象中值为 null 的成员（对象/数组深度遍历，对照 Rust strip_nulls）。
func stripNulls(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, val := range t {
			if val == nil {
				delete(t, k) // 剔除 null 成员（NON_NULL 语义）
			} else {
				t[k] = stripNulls(val)
			}
		}
		return t
	case []any:
		for i, val := range t {
			t[i] = stripNulls(val) // 数组元素递归（不剔除数组里的 null 元素，只剔对象成员）
		}
		return t
	default:
		return v
	}
}

// javaDoubleToString 逐位复刻 Java Double.toString（对照 Rust java_double_to_string，partition/mod.rs）。
//
// 【为什么需要】HASH 模式下浮点字段的存储值是字符串。Java/Rust 写 "1.0"、"1.0E10"，Go 标准库
// strconv.FormatFloat(_, 'g', ...) 写 "1"、"1e+10" → 跨语言 HASH 字段字节分叉。这里复刻 Java：
//   - 整数值补 ".0"（1.0 → "1.0"）；
//   - 指数在 [-3,6] 用十进制，否则用科学计数法 "d.ddddE±exp"（大写 E）；
//   - NaN/±Infinity/±0.0 特例。
//
// ⚠ 残留：极少数"最短表示"在 Go/Java dtoa 选位上可能 1 位之差（深层 dtoa 差异，同 Rust 注释），
// 典型业务值（价格/数量）一致。
func javaDoubleToString(v float64) string {
	if math.IsNaN(v) {
		return "NaN"
	}
	if math.IsInf(v, 0) {
		if v > 0 {
			return "Infinity"
		}
		return "-Infinity"
	}
	if v == 0 {
		if math.Signbit(v) {
			return "-0.0"
		}
		return "0.0"
	}
	neg := v < 0
	// Go 'e' + 精度 -1 = 最短尾数 + 指数（一位整数位）：如 "1.23456e+02"、"1e+00"、"1e-01"。
	s := strconv.FormatFloat(math.Abs(v), 'e', -1, 64)
	ei := strings.IndexByte(s, 'e')
	mant := s[:ei]
	exp, _ := strconv.Atoi(s[ei+1:]) // "+02"/"-01" → 2/-1
	digits := strings.ReplaceAll(mant, ".", "")
	var body string
	if exp >= -3 && exp <= 6 {
		// 十进制：小数点在从左数第 (exp+1) 位之后
		point := exp + 1
		n := len(digits)
		switch {
		case point <= 0:
			body = "0." + strings.Repeat("0", -point) + digits
		case point >= n:
			body = digits + strings.Repeat("0", point-n) + ".0"
		default:
			body = digits[:point] + "." + digits[point:]
		}
	} else {
		// 科学计数法：d.ddddE±exp（尾数至少一位小数，大写 E）
		frac := "0"
		if len(digits) > 1 {
			frac = digits[1:]
		}
		body = digits[:1] + "." + frac + "E" + strconv.Itoa(exp)
	}
	if neg {
		return "-" + body
	}
	return body
}
