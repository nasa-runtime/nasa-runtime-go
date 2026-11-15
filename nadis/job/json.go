package job

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"unicode/utf8"
)

const (
	MaxJSONPayloadDepth = 64
	MaxJSONPayloadNodes = 100000
)

type payloadJSONState struct {
	decoder *json.Decoder
	nodes   int
}

// ValidateJSONPayload 业务作用：在业务类型绑定前严格核对单个JSON值，拒绝重复键、动态类型元数据与失控结构而保留原文字节。
// 参数说明：
// - body：最多MaxPayloadBytes的稳定原始JSON正文，调用期间不得并发修改；不包含Base64封装。
// 返回：合法UTF8与Unicode标量、有限数值、根深度0且不超过64、包含对象键的节点总数不超过100000时成功；失败只返回固定ErrPayload。
func ValidateJSONPayload(body []byte) error {
	// 字节和Unicode门禁先于token缓冲与对象键集合分配，标准库不能以替代字符改变业务材料。
	if len(body) > MaxPayloadBytes || !utf8.Valid(body) || !payloadJSONSurrogates(body) {
		return ErrPayload
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	state := payloadJSONState{
		decoder: decoder,
	}
	if err := state.value(0); err != nil {
		return err
	}
	// 尾随材料不能被当成下一条消息丢弃，只有完整单值才是同一份可交付载荷。
	if _, err := decoder.Token(); err != io.EOF {
		return ErrPayload
	}
	return nil
}

// value 业务作用：在读取每个JSON节点前核对共享深度和数量，结构检查不构建业务对象或执行用户代码。
// 参数说明：
// - depth：当前节点相对根的深度，根为0。
// 返回：当前节点及全部子节点均合法时成功；任何结构、编码或预算拒绝停止整份载荷。
func (s *payloadJSONState) value(depth int) error {
	if depth > MaxJSONPayloadDepth || !s.consume() {
		return ErrPayload
	}
	token, err := s.decoder.Token()
	if err != nil {
		return ErrPayload
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			keys := make(map[string]struct{})
			for s.decoder.More() {
				if !s.consume() {
					return ErrPayload
				}
				token, err := s.decoder.Token()
				key, ok := token.(string)
				if err != nil || !ok || key == "@class" || key == "@type" {
					return ErrPayload
				}
				// 按解码后完整名称去重，转义别名不能先被映射覆盖而绕过唯一性检查。
				if _, exists := keys[key]; exists {
					return ErrPayload
				}
				keys[key] = struct{}{}
				if err := s.value(depth + 1); err != nil {
					return err
				}
			}
			return s.end('}')
		case '[':
			for s.decoder.More() {
				if err := s.value(depth + 1); err != nil {
					return err
				}
			}
			return s.end(']')
		default:
			return ErrPayload
		}
	case json.Number:
		number, err := strconv.ParseFloat(string(value), 64)
		if err != nil || math.IsInf(number, 0) || math.IsNaN(number) {
			return ErrPayload
		}
	case string, bool, nil:
	default:
		return ErrPayload
	}
	return nil
}

// consume 业务作用：对容器、标量和对象键使用同一份结构额度，不能让宽对象获得未计费的键集合。
// 参数说明: 无。
// 返回：尚有节点额度时计入一次并返回true，达到上限后返回false且不继续分配。
func (s *payloadJSONState) consume() bool {
	if s.nodes >= MaxJSONPayloadNodes {
		return false
	}
	s.nodes++
	return true
}

// end 业务作用：确认当前容器完整闭合，避免截断结构以已读部分成功结束。
// 参数说明：
// - expected：当前容器要求的结束符。
// 返回：实际token与预期结束符相同时成功，语法或截断只返回固定拒绝。
func (s *payloadJSONState) end(expected json.Delim) error {
	token, err := s.decoder.Token()
	if err != nil || token != expected {
		return ErrPayload
	}
	return nil
}

// payloadJSONSurrogates 业务作用：在标准JSON解码前拒绝孤立UTF16代理项，避免不合法Unicode被静默替代后改变键或正文。
// 参数说明：
// - body：已经通过UTF8门禁且有界的原始JSON字节。
// 返回：所有字符串Unicode转义都是标量或完整代理对时为true，其它JSON语法仍由token解析器核对。
func payloadJSONSurrogates(body []byte) bool {
	quoted := false
	for index := 0; index < len(body); index++ {
		if body[index] == '"' {
			quoted = !quoted
			continue
		}
		if !quoted || body[index] != '\\' {
			continue
		}
		index++
		if index >= len(body) || body[index] != 'u' {
			continue
		}
		code, ok := payloadHexUnit(body, index+1)
		if !ok {
			return false
		}
		index += 4
		if code >= 0xdc00 && code <= 0xdfff {
			return false
		}
		if code >= 0xd800 && code <= 0xdbff {
			if index+2 >= len(body) || body[index+1] != '\\' || body[index+2] != 'u' {
				return false
			}
			low, ok := payloadHexUnit(body, index+3)
			if !ok || low < 0xdc00 || low > 0xdfff {
				return false
			}
			index += 6
		}
	}
	return true
}

// payloadHexUnit 业务作用：读取固定四位Unicode转义单元，保持辅助工作不依赖正文长度分配。
// 参数说明：
// - body：稳定的原始JSON字节。
// - offset：预期四位十六进制单元的起点。
// 返回：完整合法单元及true；截断或非十六进制返回false。
func payloadHexUnit(body []byte, offset int) (uint16, bool) {
	if offset > len(body)-4 {
		return 0, false
	}
	var value uint16
	for _, character := range body[offset : offset+4] {
		value <<= 4
		switch {
		case character >= '0' && character <= '9':
			value |= uint16(character - '0')
		case character >= 'a' && character <= 'f':
			value |= uint16(character-'a') + 10
		case character >= 'A' && character <= 'F':
			value |= uint16(character-'A') + 10
		default:
			return 0, false
		}
	}
	return value, true
}
