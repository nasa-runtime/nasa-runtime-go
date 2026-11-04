package search

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
)

// encode.go —— 跨语言字节保真的两个编码 helper（对照 Rust search/mod.rs 与 nedis-derive）。
//
// 【为什么需要它们】RediSearch 的 JSON_ARRAY 模式让 Java/Rust/Go 节点共享同一个数组 key，
// HASH 模式的字段值字符串也要跨语言一致。Go 标准库的默认行为与 Java/Rust 不一致，会导致
// 同一逻辑文档跨语言字节分叉（字段多/少、浮点写法不同），故这里逐字节对齐。

// toJSONOmitNull 把文档序列化为 JSON 串，但**递归剔除所有值为 null 的对象成员**
// （对照 Rust to_json_omit_null / Java @JsonInclude(NON_NULL)）。
//
// 【为什么不能用 Go 的 omitempty】encoding/json 的 omitempty 语义与 NON_NULL 不同：
// 它对 0/""/false 这些零值也省略（NON_NULL 不省略），且对无 tag 字段完全不省略，会写出 "f":null。
// 跨语言共享 JSON_ARRAY key 时，Go 写的子文档会比 Java/Rust 多/少字段 → 读回不一致。
// 这里序列化到通用结构后递归 strip null，与字段是否标 tag 无关，确定性对齐。
func toJSONOmitNull(doc any) ([]byte, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, codecErr("JSON 序列化失败: %v", err)
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, codecErr("JSON 反解失败: %v", err)
	}
	v = stripNulls(v)
	out, err := json.Marshal(v)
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
