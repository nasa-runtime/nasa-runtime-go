package naws_proto

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"unicode/utf8"
)

// ErrSchemaJSON 表示原 JSON 对象结构或标量词法未通过有界解析。
var ErrSchemaJSON = errors.New("proto: invalid dynamic JSON")

type schemaJSONParser struct {
	decoder   *json.Decoder
	remaining int
	depth     int
}

// parseSchemaJSON 业务作用：在绑定字段前校验整个 JSON 文档，包括业务会跳过的未知字段。
// 参数说明：
// - data：受完整消息上限约束的原 JSON 字节。
// - limits：本计划共享的值数量和展开层数边界。
// 返回：唯一键、严格字符、保留数值词法的完整节点；异常结构或多余正文拒绝。
func parseSchemaJSON(data []byte, limits SchemaLimits) (any, error) {
	if !utf8.Valid(data) || !schemaJSONSurrogatesValid(data) {
		return nil, ErrSchemaJSON
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	parser := schemaJSONParser{
		decoder:   decoder,
		remaining: limits.MaxValues,
		depth:     2*limits.MaxDepth + 2,
	}
	value, err := parser.read(0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, ErrSchemaJSON
	}
	return value, nil
}

// read 业务作用：逐节点扣除共享解析预算，并保留整数和浮点词法用于后续类型匹配。
// 参数说明：
// - depth：从解析根开始的当前 JSON 深度。
// 返回：单个完整节点；重复键、无界结构、非有限数字词法或格式错误拒绝。
func (p *schemaJSONParser) read(depth int) (any, error) {
	if depth > p.depth || p.remaining == 0 {
		return nil, ErrSchemaJSON
	}
	p.remaining--
	token, err := p.decoder.Token()
	if err != nil {
		return nil, ErrSchemaJSON
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			return p.readObject(depth + 1)
		case '[':
			return p.readArray(depth + 1)
		default:
			return nil, ErrSchemaJSON
		}
	case json.Number:
		// 确保连未知字段也不接受 JSON 解析器无法表示的极端数字；绑定时才处理目标位宽。
		if _, err := value.Float64(); err != nil {
			return nil, ErrSchemaJSON
		}
	}
	return token, nil
}

// readObject 业务作用：按原 JSON 文档顺序验证键唯一性，禁止不同消费者选择重复字段的不同版本。
// 参数说明：
// - depth：对象各成员的深度。
// 返回：完整且唯一键的节点映射；输入错误时不交付部分对象。
func (p *schemaJSONParser) readObject(depth int) (map[string]any, error) {
	object := make(map[string]any)
	for p.decoder.More() {
		token, err := p.decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, ErrSchemaJSON
		}
		if _, duplicate := object[key]; duplicate {
			return nil, ErrSchemaJSON
		}
		value, err := p.read(depth)
		if err != nil {
			return nil, err
		}
		object[key] = value
	}
	if token, err := p.decoder.Token(); err != nil || token != json.Delim('}') {
		return nil, ErrSchemaJSON
	}
	return object, nil
}

// readArray 业务作用：以共享节点和深度预算保存原有成员顺序，不按外部声明预分配。
// 参数说明：
// - depth：数组各成员的实际深度。
// 返回：完整数组；截断、超限或不完整元素拒绝。
func (p *schemaJSONParser) readArray(depth int) ([]any, error) {
	values := []any{}
	for p.decoder.More() {
		value, err := p.read(depth)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	if token, err := p.decoder.Token(); err != nil || token != json.Delim(']') {
		return nil, ErrSchemaJSON
	}
	return values, nil
}

// schemaJSONSurrogatesValid 业务作用：拒绝标准 JSON 解码器会静默替换的孤立 UTF-16 surrogate，使跨语言字段身份一致。
// 参数说明：
// - data：已经验证原 UTF-8 的业务文档。
// 返回：所有转义的 surrogate 都成对时为 true；普通 JSON 语法随后由解析器检查。
func schemaJSONSurrogatesValid(data []byte) bool {
	quoted := false
	for i := 0; i < len(data); i++ {
		if data[i] == '"' {
			quoted = !quoted
			continue
		}
		if !quoted || data[i] != '\\' {
			continue
		}
		i++
		if i == len(data) {
			return false
		}
		if data[i] != 'u' {
			continue
		}
		if len(data)-i < 5 {
			return false
		}
		unit, err := strconv.ParseUint(string(data[i+1:i+5]), 16, 16)
		if err != nil {
			return false
		}
		i += 4
		if unit >= 0xdc00 && unit <= 0xdfff {
			return false
		}
		if unit < 0xd800 || unit > 0xdbff {
			continue
		}
		if len(data)-i < 7 || data[i+1] != '\\' || data[i+2] != 'u' {
			return false
		}
		low, err := strconv.ParseUint(string(data[i+3:i+7]), 16, 16)
		if err != nil || low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return !quoted
}
