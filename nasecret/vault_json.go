package nasecret

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"unicode/utf8"
)

type vaultJSONReader struct {
	ctx     context.Context
	decoder *json.Decoder
	field   string
	maximum int
	fields  int
	result  []byte
}

// decodeVaultResponse 业务作用：只从明确的data.data字符串映射交付指定字段，拒绝歧义、替换字符和无界结构工作。
// 参数说明：
// - ctx：解析与交付预算，取消时清除已经形成的未交付字段。
// - body：已经完成真实Close的有限原文，仍由调用方负责清除。
// - field：经过引用校验的精确字段名，区分大小写。
// - maximum：交付字段UTF-8字节数的剩余额度。
// 返回：非空独占字节；重复的直接对象键、非字符串材料、超过128层或4096个直接字段等输入被拒绝。
func decodeVaultResponse(ctx context.Context, body []byte, field string, maximum int) (result []byte, err error) {
	reader := vaultJSONReader{
		ctx:     ctx,
		decoder: json.NewDecoder(bytes.NewReader(body)),
		field:   field,
		maximum: maximum,
	}
	delivered := false
	defer func() {
		if !delivered {
			erase(reader.result)
		}
	}()
	if err := vaultJSONPreflight(ctx, body); err != nil {
		return nil, err
	}
	reader.decoder.UseNumber()
	if err := reader.object(0); err != nil {
		return nil, err
	}
	if _, err := reader.decoder.Token(); err != io.EOF {
		return nil, ErrVaultResponse
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	delivered = true
	return reader.result, nil
}

// object 业务作用：逐层验证KV v2信封，只有精确小写data字段能进入下一层授权材料。
// 参数说明：
// - level：零为响应对象，一为data信封，二为最终字符串映射。
// 返回：信封完整、直接键唯一且指定材料存在时成功；其它结构不交付已复制字段。
func (r *vaultJSONReader) object(level int) error {
	token, err := r.decoder.Token()
	if err != nil || token != json.Delim('{') {
		return ErrVaultResponse
	}
	seen := make(map[string]struct{})
	found := false
	for r.decoder.More() {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		r.fields++
		if r.fields > 4096 {
			return ErrVaultLimit
		}
		token, err := r.decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return ErrVaultResponse
		}
		if _, duplicate := seen[key]; duplicate {
			// 同一对象内不依赖解析器的首值或末值规则，避免响应含义由实现差异决定。
			return ErrVaultResponse
		}
		seen[key] = struct{}{}
		if level < 2 && key == "data" {
			if err := r.object(level + 1); err != nil {
				return err
			}
			found = true
			continue
		}
		if err := r.value(level == 2, key == r.field); err != nil {
			return err
		}
		if level == 2 && key == r.field {
			found = true
		}
	}
	token, err = r.decoder.Token()
	if err != nil || token != json.Delim('}') || !found {
		return ErrVaultResponse
	}
	return nil
}

// value 业务作用：忽略信封元数据，只把字符串映射中的指定字段转成可移交缓冲。
// 参数说明：
// - material：当前是否位于必须全部为字符串的材料映射。
// - selected：字段名是否精确命中请求，不影响其它材料值的类型校验。
// 返回：有效值被消费；临时原文始终清除，所选字段为空或超额时不建立结果副本。
func (r *vaultJSONReader) value(material, selected bool) error {
	var raw json.RawMessage
	defer func() {
		erase(raw)
	}()
	if err := r.decoder.Decode(&raw); err != nil {
		return ErrVaultResponse
	}
	if !material {
		return nil
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return ErrVaultResponse
	}
	if !selected {
		return nil
	}
	var value string
	if err := json.Unmarshal(trimmed, &value); err != nil || value == "" {
		return ErrVaultResponse
	}
	if len(value) > r.maximum {
		return ErrVaultLimit
	}
	r.result = []byte(value)
	return nil
}

// vaultJSONPreflight 业务作用：在标准JSON解码前限制嵌套并拒绝Unicode替换，以保留材料原始字节含义。
// 参数说明：
// - ctx：每4096字节复核一次的解析预算。
// - body：最多8MiB的完整响应，标准解码器随后负责其余语法验证。
// 返回：有效UTF-8、成对代理项和最多128层结构时成功；非法Unicode不被悄悄替换为U+FFFD。
func vaultJSONPreflight(ctx context.Context, body []byte) error {
	if len(body) > MaxVaultResponseBytes {
		return ErrVaultLimit
	}
	if !utf8.Valid(body) {
		return ErrVaultResponse
	}
	quoted, depth := false, 0
	nextCheck := 0
	for i := 0; i < len(body); i++ {
		if i >= nextCheck {
			if err := ctx.Err(); err != nil {
				return err
			}
			nextCheck = i + 4096
		}
		b := body[i]
		if b == '"' {
			quoted = !quoted
			continue
		}
		if quoted {
			if b != '\\' {
				continue
			}
			i++
			if i >= len(body) {
				return ErrVaultResponse
			}
			if body[i] != 'u' {
				continue
			}
			value, valid := vaultHexQuad(body[i+1:])
			if !valid || value >= 0xdc00 && value <= 0xdfff {
				return ErrVaultResponse
			}
			i += 4
			if value >= 0xd800 && value <= 0xdbff {
				if i+6 >= len(body) || body[i+1] != '\\' || body[i+2] != 'u' {
					return ErrVaultResponse
				}
				low, valid := vaultHexQuad(body[i+3:])
				if !valid || low < 0xdc00 || low > 0xdfff {
					return ErrVaultResponse
				}
				i += 6
			}
			continue
		}
		if b == '{' || b == '[' {
			depth++
			if depth > 128 {
				return ErrVaultLimit
			}
		} else if b == '}' || b == ']' {
			depth--
		}
	}
	return nil
}

// vaultHexQuad 业务作用：识别JSON Unicode转义的固定四位值，供代理项完整性门禁使用。
// 参数说明：
// - raw：转义字母u之后尚未消费的原文。
// 返回：前四位全为十六进制时返回其数值与true；缺位或非法字符返回false。
func vaultHexQuad(raw []byte) (uint16, bool) {
	if len(raw) < 4 {
		return 0, false
	}
	var value uint16
	for _, b := range raw[:4] {
		value <<= 4
		switch {
		case b >= '0' && b <= '9':
			value += uint16(b - '0')
		case b >= 'a' && b <= 'f':
			value += uint16(b-'a') + 10
		case b >= 'A' && b <= 'F':
			value += uint16(b-'A') + 10
		default:
			return 0, false
		}
	}
	return value, true
}
