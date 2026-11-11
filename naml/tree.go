package naml

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

type evaluator struct {
	ctx          context.Context
	resolver     *Resolver
	nodes        map[string]any
	cache        map[string]any
	active       map[string]bool
	dependencies map[string]map[string]struct{}
	environment  map[string]map[string]struct{}
	literals     map[string]string
	report       Report
}

// freeze 业务作用：在分配候选容器和字符串副本前校验结构预算，避免外部可变值进入求值缓存。
// 参数说明：
// - value：当前输入节点；只接收明确支持的容器与标量类型。
// - path：已规范化的字段位置，不写入日志。
// - depth：当前容器深度；循环容器同样会被有限深度拒绝。
// 返回：独立节点及索引；非法结构、编码、路径或预算失败不发布部分候选。
func (e *evaluator) freeze(value any, path string, depth int) (any, error) {
	if err := e.ctx.Err(); err != nil {
		return nil, err
	}
	l := e.resolver.options.Limits
	if depth > l.Depth || e.report.Nodes >= l.Nodes || len(path) > 4096 || len(path) > l.PathBytes-e.report.PathBytes {
		return nil, &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	e.report.Nodes++
	e.report.PathBytes += len(path)
	var result any
	switch current := value.(type) {
	case map[string]any:
		if len(current) > l.Nodes-e.report.Nodes {
			return nil, &ConfigError{
				kind: Limit,
				path: path,
			}
		}
		keys := make([]string, 0, len(current))
		for key := range current {
			if !utf8.ValidString(key) {
				return nil, &ConfigError{
					kind: Encoding,
					path: path,
				}
			}
			// 路径预算使用规范对象选择器，字面标点不能与嵌套字段共用节点索引。
			if key == "" || !e.resolver.options.AllowLiteralKeys && strings.ContainsAny(key, ".[]") || strings.ContainsFunc(key, unicode.IsControl) {
				return nil, &ConfigError{
					kind: Invalid,
					path: path,
				}
			}
			if len(key) > 4096 || len(key) > l.TextBytes-e.report.TextBytes {
				return nil, &ConfigError{
					kind: Limit,
					path: path,
				}
			}
			e.report.TextBytes += len(key)
			keys = append(keys, key)
		}
		sort.Strings(keys)
		output := make(map[string]any, len(current))
		for _, key := range keys {
			child, err := e.freeze(current[key], fieldPath(path, key), depth+1)
			if err != nil {
				return nil, err
			}
			output[strings.Clone(key)] = child
		}
		result = output
	case []any:
		if len(current) > l.Nodes-e.report.Nodes {
			return nil, &ConfigError{
				kind: Limit,
				path: path,
			}
		}
		output := make([]any, len(current))
		for index, item := range current {
			child, err := e.freeze(item, path+"["+strconv.Itoa(index)+"]", depth+1)
			if err != nil {
				return nil, err
			}
			output[index] = child
		}
		result = output
	case string:
		if !utf8.ValidString(current) {
			return nil, &ConfigError{
				kind: Encoding,
				path: path,
			}
		}
		if len(current) > l.StringBytes || len(current) > l.TextBytes-e.report.TextBytes {
			return nil, &ConfigError{
				kind: Limit,
				path: path,
			}
		}
		e.report.TextBytes += len(current)
		result = strings.Clone(current)
	default:
		// 原始数字文本也先计入输入门禁，避免转换阶段复制超额材料。
		if number, ok := value.(json.Number); ok && (len(number) > l.StringBytes || len(number) > l.TextBytes-e.report.TextBytes) {
			return nil, &ConfigError{
				kind: Limit,
				path: path,
			}
		}
		scalar, err := normalizeScalar(value)
		if err != nil {
			return nil, &ConfigError{
				kind: Binding,
				path: path,
			}
		}
		text := "null"
		if scalar != nil {
			text, _ = scalarText(scalar)
		}
		inputBytes := len(text)
		if number, ok := value.(json.Number); ok {
			inputBytes = len(number)
		}
		if inputBytes > l.TextBytes-e.report.TextBytes {
			return nil, &ConfigError{
				kind: Limit,
				path: path,
			}
		}
		e.report.TextBytes += inputBytes
		result = scalar
	}
	e.nodes[path] = result
	return result, nil
}

// normalizeScalar 业务作用：固定内存配置的标量模型并保留负零，禁止任意对象或非有限数值隐式字符串化。
// 参数说明：
// - value：调用方已取得的原生标量或 json.Number。
// 返回：nil/bool/int64/uint64/float64；不支持类型和数值越界返回 Binding。
func normalizeScalar(value any) (any, error) {
	switch current := value.(type) {
	case nil, bool:
		return current, nil
	case int, int8, int16, int32, int64:
		return reflect.ValueOf(current).Int(), nil
	case uint, uint8, uint16, uint32, uint64:
		return reflect.ValueOf(current).Uint(), nil
	case float32:
		return normalizeScalar(float64(current))
	case float64:
		if !math.IsNaN(current) && !math.IsInf(current, 0) {
			return current, nil
		}
	case json.Number:
		text := string(current)
		if !json.Valid([]byte(text)) {
			break
		}
		if text == "-0" || strings.ContainsAny(text, ".eE") {
			number, err := strconv.ParseFloat(text, 64)
			if err == nil {
				return normalizeScalar(number)
			}
		} else if strings.HasPrefix(text, "-") {
			if number, err := strconv.ParseInt(text, 10, 64); err == nil {
				return number, nil
			}
		} else if number, err := strconv.ParseUint(text, 10, 64); err == nil {
			return number, nil
		}
	}
	return nil, &ConfigError{kind: Binding}
}

// scalarText 业务作用：只把标量转为内嵌引用文本，不能把容器或 null 悄悄复制到字符串。
// 参数说明：
// - value：已经归一化的标量。
// 返回：无额外引号的字符串或 Binding；浮点使用最短往返表示并保留浮点身份。
func scalarText(value any) (string, error) {
	switch current := value.(type) {
	case string:
		return current, nil
	case bool:
		return strconv.FormatBool(current), nil
	case int64:
		return strconv.FormatInt(current, 10), nil
	case uint64:
		return strconv.FormatUint(current, 10), nil
	case float64:
		// 中等数量级保留十进制形式与浮点身份，其余使用显式指数符号。
		format := byte('e')
		magnitude := math.Abs(current)
		if magnitude == 0 || magnitude >= 1e-5 && magnitude < 1e16 {
			format = 'f'
		}
		text := strconv.FormatFloat(current, format, -1, 64)
		if before, exponent, found := strings.Cut(text, "e"); found {
			number, _ := strconv.Atoi(exponent)
			sign := ""
			if number >= 0 {
				sign = "+"
			}
			return before + "e" + sign + strconv.Itoa(number), nil
		}
		if !strings.Contains(text, ".") {
			text += ".0"
		}
		return text, nil
	default:
		return "", &ConfigError{kind: Binding}
	}
}

// fieldPath 业务作用：构造已校验键的确切子字段身份，不改写键的大小写或 Unicode。
// 参数说明：
// - parent：父路径，根为空。
// - key：已经验证的原字段名，不能用路径语法改写其身份。
// 返回：裸字段或双引号对象段组成的规范路径，调用者随后检查累计路径容量。
func fieldPath(parent, key string) string {
	part := canonicalConfigKey(key)
	if parent == "" {
		return part
	}
	if part[0] == '[' {
		return parent + part
	}
	return parent + "." + part
}

// copyValue 业务作用：交付独立配置容器，保留已冻结字符串与标量的不可变值语义。
// 参数说明：
// - value：已经通过所有结构和深度限额的结果。
// 返回：独立映射或数组，不能通过修改容器影响原候选。
func copyValue(value any) any {
	switch current := value.(type) {
	case map[string]any:
		result := make(map[string]any, len(current))
		for key, child := range current {
			result[key] = copyValue(child)
		}
		return result
	case []any:
		result := make([]any, len(current))
		for index, child := range current {
			result[index] = copyValue(child)
		}
		return result
	default:
		return current
	}
}

// copyAccesses 业务作用：向有权调用者交付独立且稳定排序的依赖解释。
// 参数说明：
// - source：只记录实际访问的内部关系表。
// 返回：键和值切片均与内部状态分离，不复制环境原值。
func copyAccesses(source map[string]map[string]struct{}) map[string][]string {
	result := make(map[string][]string, len(source))
	for path, entries := range source {
		values := make([]string, 0, len(entries))
		for value := range entries {
			values = append(values, value)
		}
		sort.Strings(values)
		result[path] = values
	}
	return result
}
