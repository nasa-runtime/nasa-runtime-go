package naml

import (
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// assign 业务作用：递归构造类型化私有值，原生类型不通过宽松字符串化绕过目标约束。
// 参数说明：
// - input：已冻结的节点。
// - output：仅属于本轮候选的可赋值位置。
// - path：当前规范化字段位置。
// - depth：目标构造深度，指针和接口包装也计入。
// 返回：完整字段值；类型、范围、未知字段或预算失败时不发布目标。
func (s *bindingState) assign(input any, output reflect.Value, path string, depth int) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if depth > s.options.Limits.Depth || s.report.Values >= s.options.Values {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	s.report.Values++
	failure := &ConfigError{
		kind: Binding,
		path: path,
	}
	switch output.Kind() {
	case reflect.Pointer:
		if input == nil {
			return nil
		}
		if err := s.children(1, path, depth); err != nil {
			return err
		}
		if err := s.storage(output.Type().Elem().Size(), 1, path); err != nil {
			return err
		}
		child := reflect.New(output.Type().Elem())
		if err := s.assign(input, child.Elem(), path, depth+1); err != nil {
			return err
		}
		output.Set(child)
		return nil
	case reflect.Interface:
		if output.Type().NumMethod() != 0 {
			return failure
		}
		if input == nil {
			return nil
		}
		if err := s.children(1, path, depth); err != nil {
			return err
		}
		target := reflect.TypeOf(input)
		if err := s.storage(target.Size(), 1, path); err != nil {
			return err
		}
		value := reflect.New(target).Elem()
		if err := s.assign(input, value, path, depth+1); err != nil {
			return err
		}
		output.Set(value)
		return nil
	case reflect.String:
		if value, ok := input.(string); ok {
			output.SetString(value)
			return nil
		}
	case reflect.Bool:
		switch value := input.(type) {
		case bool:
			output.SetBool(value)
			return nil
		case string:
			if value == "true" || value == "false" {
				output.SetBool(value == "true")
				return nil
			}
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		var value int64
		switch current := input.(type) {
		case int64:
			value = current
		case uint64:
			if current > math.MaxInt64 {
				return failure
			}
			value = int64(current)
		case string:
			parsed, err := strconv.ParseInt(current, 10, output.Type().Bits())
			if err != nil {
				return failure
			}
			value = parsed
		default:
			return failure
		}
		if !output.OverflowInt(value) {
			output.SetInt(value)
			return nil
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		var value uint64
		switch current := input.(type) {
		case uint64:
			value = current
		case int64:
			if current < 0 {
				return failure
			}
			value = uint64(current)
		case string:
			// 十进制无符号文本允许单个加号，不接受负号或基数前缀。
			text := strings.TrimPrefix(current, "+")
			parsed, err := strconv.ParseUint(text, 10, output.Type().Bits())
			if err != nil {
				return failure
			}
			value = parsed
		default:
			return failure
		}
		if !output.OverflowUint(value) {
			output.SetUint(value)
			return nil
		}
	case reflect.Float32, reflect.Float64:
		var value float64
		switch current := input.(type) {
		case float64:
			value = current
		case int64:
			value = float64(current)
		case uint64:
			value = float64(current)
		case string:
			// 固定十进制语法，不能让 Go 额外接受十六进制浮点或数字分隔符。
			if strings.ContainsAny(current, "xXpP_") {
				return failure
			}
			parsed, err := strconv.ParseFloat(current, output.Type().Bits())
			if err != nil {
				return failure
			}
			value = parsed
		default:
			return failure
		}
		if output.Kind() == reflect.Float32 {
			value = float64(float32(value))
		}
		if !math.IsInf(value, 0) && !math.IsNaN(value) {
			output.SetFloat(value)
			return nil
		}
	case reflect.Struct:
		if value, ok := input.(map[string]any); ok {
			return s.structure(value, output, path, depth)
		}
	case reflect.Slice, reflect.Array:
		if value, ok := input.([]any); ok {
			if err := s.children(len(value), path, depth); err != nil {
				return err
			}
			if output.Kind() == reflect.Array {
				if len(value) != output.Len() {
					return failure
				}
			} else {
				if err := s.storage(output.Type().Elem().Size(), len(value), path); err != nil {
					return err
				}
				output.Set(reflect.MakeSlice(output.Type(), len(value), len(value)))
			}
			for index, child := range value {
				if err := s.assign(child, output.Index(index), path+"["+strconv.Itoa(index)+"]", depth+1); err != nil {
					return err
				}
			}
			return nil
		}
	case reflect.Map:
		if value, ok := input.(map[string]any); ok && output.Type().Key().Kind() == reflect.String {
			if err := s.children(len(value), path, depth); err != nil {
				return err
			}
			if err := s.storage(output.Type().Key().Size(), len(value), path); err != nil {
				return err
			}
			if err := s.storage(output.Type().Elem().Size(), len(value), path); err != nil {
				return err
			}
			output.Set(reflect.MakeMapWithSize(output.Type(), len(value)))
			keys := make([]string, 0, len(value))
			for key := range value {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				child := reflect.New(output.Type().Elem()).Elem()
				if err := s.assign(value[key], child, fieldPath(path, key), depth+1); err != nil {
					return err
				}
				name := reflect.New(output.Type().Key()).Elem()
				name.SetString(key)
				output.SetMapIndex(name, child)
			}
			return nil
		}
	}
	return failure
}

type bindingField struct {
	index    int
	optional bool
}

// children 业务作用：在分配间接目标或容器存储前核对最小后续工作量。
// 参数说明：
// - count：至少需要构造的直接子值数量。
// - path：当前配置位置。
// - depth：父目标深度。
// 返回：直接子值可进入剩余预算时成功；后续嵌套仍逐值检查，不提前消耗计数。
func (s *bindingState) children(count int, path string, depth int) error {
	if count > s.options.Values-s.report.Values || count > 0 && depth >= s.options.Limits.Depth {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	return nil
}

// structure 业务作用：按明确字段声明绑定映射，禁止隐式大小写匹配、嵌入展开和歧义覆盖。
// 参数说明：
// - input：已冻结的映射。
// - output：本轮候选结构体；不调用任何反序列化方法。
// - path：当前配置位置。
// - depth：当前目标深度。
// 返回：所有必填字段完整且未知字段策略满足时成功；缺失、重名、非法标签或子字段错误拒绝。
func (s *bindingState) structure(input map[string]any, output reflect.Value, path string, depth int) error {
	count := output.NumField()
	if count > s.options.Fields-s.report.Fields {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	s.report.Fields += count
	fields := make(map[string]bindingField, count)
	for index := 0; index < count; index++ {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		field := output.Type().Field(index)
		if !field.IsExported() {
			continue
		}
		if len(field.Tag) > MaxBindingTagBytes {
			return &ConfigError{
				kind: Limit,
				path: path,
			}
		}
		name, optional := field.Name, field.Type.Kind() == reflect.Pointer
		if tag, exists := field.Tag.Lookup("naml"); exists {
			if tag == "-" {
				continue
			}
			namePart, option, hasOption := strings.Cut(tag, ",")
			if hasOption && option != "optional" {
				return &ConfigError{
					kind: Binding,
					path: path,
				}
			}
			if namePart != "" {
				name = namePart
			}
			optional = optional || hasOption
		}
		// 目标标签精确匹配原键，点和方括号不授予字段展开或深层绑定权限。
		if name == "" || len(name) > 4096 || !utf8.ValidString(name) || !s.options.AllowLiteralKeys && strings.ContainsAny(name, ".[]") || strings.ContainsFunc(name, unicode.IsControl) {
			return &ConfigError{
				kind: Binding,
				path: path,
			}
		}
		if _, exists := fields[name]; exists {
			return &ConfigError{
				kind: Binding,
				path: path,
			}
		}
		fields[name] = bindingField{
			index:    index,
			optional: optional,
		}
	}
	// 未声明字段默认拒绝；忽略策略也不跳过此前对完整输入的结构和容量检查。
	if !s.options.AllowUnknownFields {
		for key := range input {
			if _, exists := fields[key]; !exists {
				return &ConfigError{
					kind: Binding,
					path: fieldPath(path, key),
				}
			}
		}
	}
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		field := fields[name]
		value, exists := input[name]
		if !exists {
			if field.optional {
				continue
			}
			// 缺失必填字段不能沿用旧目标值，否则不同候选会混成半更新配置。
			return &ConfigError{
				kind: Binding,
				path: fieldPath(path, name),
			}
		}
		if err := s.assign(value, output.Field(field.index), fieldPath(path, name), depth+1); err != nil {
			return err
		}
	}
	return nil
}
