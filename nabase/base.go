// Package nabase 提供通用响应结构，日期工具由 nabase/date 子包提供。
// 响应中的可选字段保留缺失与空值的区别；本包不创建连接或后台任务。
package nabase

import (
	"bytes"
	"encoding/json"
	"errors"
)

// ErrBaseResponseJSON 表示远端业务响应缺少业务码或违反响应字段合同。
var ErrBaseResponseJSON = errors.New("nabase: invalid business response")

var responseJSONFieldIndex = map[string]int{
	"code": 0,
	"msg":  1,
	"aes":  2,
	"data": 3,
}

// BaseResponse 是泛型响应壳。T 为 data 的具体类型。
type BaseResponse[T any] struct {
	// Code 业务状态码：200 成功，非 200 失败。始终序列化（不加 omitempty）。
	Code int `json:"code"`
	// Msg 提示信息；nil → 省略。用指针以区分「无」与「空字符串」。
	Msg *string `json:"msg,omitempty"`
	// Aes 需要加密时返回的 AES 密钥；nil → 省略。
	Aes *string `json:"aes,omitempty"`
	// Data 具体数据；nil → 省略。用 *T 保证零值（如 0）也能被序列化出来。
	Data *T `json:"data,omitempty"`
}

// Ok 业务作用：构造携带业务载荷的成功响应。
// 参数说明：
// - data：必须作为显式 data 交付的业务数据。
// 返回：业务码 200，保持零值或空载荷的显式存在。
func Ok[T any](data T) BaseResponse[T] {
	return BaseResponse[T]{
		Code: 200,
		Data: &data,
	}
}

// Err 业务作用：用稳定业务码和提示文本构造失败回执。
// 参数说明：
// - code：协议约定的有符号 32 位业务码。
// - msg：由宿主确定可对外返回的业务提示。
// 返回：保留显式消息和原业务码。
func Err[T any](code int, msg string) BaseResponse[T] {
	return BaseResponse[T]{
		Code: code,
		Msg:  &msg,
	}
}

// WithAes 业务作用：为当前加密响应绑定协议规定的 AES 字段。
// 参数说明：
// - aes：宿主已确定可随当前响应交付的密钥或密钥标识。
// 返回：带新 AES 字段的响应副本。
func (r BaseResponse[T]) WithAes(aes string) BaseResponse[T] {
	r.Aes = &aes
	return r
}

// MarshalJSON 业务作用：将业务响应写入跨服务 JSON，确保接收方可以按有符号 32 位整数读取状态码。
// 参数说明: 无。
// 返回：合法响应的完整 JSON，越界时返回 ErrBaseResponseJSON，载荷编码失败时保留其错误。
func (r BaseResponse[T]) MarshalJSON() ([]byte, error) {
	// 业务码不可截断或回绕，否则接收方可能把失败解释为成功。
	if int(int32(r.Code)) != r.Code {
		return nil, ErrBaseResponseJSON
	}
	type wire BaseResponse[T]
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	// 由外层编码器选择 HTML 转义策略，避免强制改变宿主的正文。
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(wire(r)); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(body.Bytes(), []byte{'\n'}), nil
}

// UnmarshalJSON 业务作用：从远端 JSON 验证完整响应合同后发布业务码和类型化数据。
// 参数说明：
// - source：业务响应的唯一 JSON 值，使用命名对象或按原字段顺序的数组。
// 返回：完整响应通过后替换接收者。缺码、越界、重复已知字段或类型无效时保留此前值。
func (r *BaseResponse[T]) UnmarshalJSON(source []byte) error {
	if r == nil {
		return ErrBaseResponseJSON
	}
	decoder := json.NewDecoder(bytes.NewReader(source))
	first, err := decoder.Token()
	if err != nil {
		return ErrBaseResponseJSON
	}
	var code json.RawMessage
	var candidate BaseResponse[T]
	fields := [...]any{
		&code,
		&candidate.Msg,
		&candidate.Aes,
		&candidate.Data,
	}
	switch first {
	case json.Delim('{'):
		var seen uint8
		for decoder.More() {
			field, err := decoder.Token()
			if err != nil {
				return ErrBaseResponseJSON
			}
			name, ok := field.(string)
			if !ok {
				return ErrBaseResponseJSON
			}
			var ignored json.RawMessage
			var target any = &ignored
			if index, known := responseJSONFieldIndex[name]; known {
				bit := uint8(1 << index)
				if seen&bit != 0 {
					return ErrBaseResponseJSON
				}
				seen |= bit
				target = fields[index]
			}
			if decoder.Decode(target) != nil {
				return ErrBaseResponseJSON
			}
		}
	case json.Delim('['):
		for index := 0; decoder.More(); index++ {
			if index >= len(fields) || decoder.Decode(fields[index]) != nil {
				return ErrBaseResponseJSON
			}
		}
	default:
		return ErrBaseResponseJSON
	}
	if _, err := decoder.Token(); err != nil || len(bytes.Trim(source[decoder.InputOffset():], " \t\r\n")) != 0 {
		return ErrBaseResponseJSON
	}
	var number *int32
	if string(code) == "-0" || json.Unmarshal(code, &number) != nil || number == nil {
		return ErrBaseResponseJSON
	}
	candidate.Code = int(*number)
	// 完整验证外壳及类型化正文后才发布，失败不会留下部分业务回执。
	*r = candidate
	return nil
}
