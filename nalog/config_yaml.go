package nalog

import (
	"fmt"

	"gopkg.in/yaml.v3"
)

type rawLogConfig struct {
	Format              Format    `yaml:"format"`
	Level               string    `yaml:"level"`
	Path                *string   `yaml:"path"`
	MaxFileSizeMB       *int64    `yaml:"max_file_size_mb"`
	MaxFileSize         *ByteSize `yaml:"max_file_size"`
	TotalSizeCapMB      *int64    `yaml:"total_size_cap_mb"`
	TotalSizeCap        *ByteSize `yaml:"total_size_cap"`
	MaxHistoryDays      *int64    `yaml:"max_history_days"`
	CleanHistoryOnStart *bool     `yaml:"clean_history_on_start"`
	SplitErrorFile      *bool     `yaml:"split_error_file"`
	Color               *bool     `yaml:"color"`
	Pattern             *string   `yaml:"pattern"`
}

// UnmarshalYAML 业务作用：完整验证日志字段及别名后一次更新配置，禁止冲突别名被静默择一。
// 参数说明：
// - value：日志映射节点；可选字段保留 null，值锚点最多展开 64 层，不支持合并键。
// 返回：成功整体更新；冲突、类型或容量错误保留接收者原值。yaml.v3 对整体 null 跳过本方法，应用配置层须校验该节点。
func (c *LogConfig) UnmarshalYAML(value *yaml.Node) error {
	if c == nil {
		return ErrLogConfig
	}
	normalized, err := normalizeLogYAML(value)
	if err != nil {
		return err
	}
	var raw rawLogConfig
	if err := normalized.Decode(&raw); err != nil {
		return err
	}
	*c = LogConfig{
		Format:              raw.Format,
		Level:               raw.Level,
		Path:                raw.Path,
		MaxFileSizeMB:       raw.MaxFileSizeMB,
		MaxFileSize:         raw.MaxFileSize,
		TotalSizeCapMB:      raw.TotalSizeCapMB,
		TotalSizeCap:        raw.TotalSizeCap,
		MaxHistoryDays:      raw.MaxHistoryDays,
		CleanHistoryOnStart: raw.CleanHistoryOnStart,
		SplitErrorFile:      raw.SplitErrorFile,
		Color:               raw.Color,
		Pattern:             raw.Pattern,
	}
	return nil
}

// logYAMLField 业务作用：把固定公开别名归一到同一字段身份，并确定其标量类别。
// 参数说明：
// - name：YAML 中声明的键名。
// 返回：规范字段与类型；未知键返回空值，沿用配置的未知字段忽略语义。
func logYAMLField(name string) (string, string) {
	switch name {
	case "format", "level":
		return name, "required_text"
	case "path":
		return name, "text"
	case "pattern", "log_pattern", "logPattern", "LOG_PATTERN":
		return "pattern", "text"
	case "max_file_size", "maxFileSize":
		return "max_file_size", "bytes"
	case "total_size_cap", "totalSizeCap":
		return "total_size_cap", "bytes"
	case "max_file_size_mb", "total_size_cap_mb":
		return name, "unsigned"
	case "max_history_days", "maxHistory":
		return "max_history_days", "integer"
	case "clean_history_on_start", "cleanHistoryOnStart":
		return "clean_history_on_start", "boolean"
	case "split_error_file", "color":
		return name, "boolean"
	}
	return "", ""
}

// resolveLogYAMLNode 业务作用：有界展开值引用，防止循环或缺失锚点阻塞配置准备。
// 参数说明：
// - node：输入节点或别名。
// 返回：原始终节点；不修改输入，缺失或超过 64 层别名返回配置错误。
func resolveLogYAMLNode(node *yaml.Node) (*yaml.Node, error) {
	for depth := 0; depth <= 64; depth++ {
		if node == nil {
			return nil, ErrLogConfig
		}
		if node.Kind != yaml.AliasNode {
			return node, nil
		}
		node = node.Alias
	}
	return nil, ErrLogConfig
}

// normalizeLogYAML 业务作用：在类型解码前阻止重复身份、合并覆盖和有损标量转换。
// 参数说明：
// - value：日志映射节点。
// 返回：仅包含已知规范字段的独立节点；失败不改变输入节点或运行配置。
func normalizeLogYAML(value *yaml.Node) (*yaml.Node, error) {
	value, err := resolveLogYAMLNode(value)
	if err != nil || value.Kind != yaml.MappingNode || len(value.Content)%2 != 0 {
		return nil, ErrLogConfig
	}
	normalized := &yaml.Node{
		Kind: yaml.MappingNode,
		Tag:  "!!map",
	}
	seen := make(map[string]bool)
	for index := 0; index < len(value.Content); index += 2 {
		key := value.Content[index]
		if key == nil || key.Kind != yaml.ScalarNode || key.Value == "<<" || key.Tag != "!!str" {
			// 合并键可在解码器内部绕过别名冲突裁决，必须在任何候选字段写入前拒绝。
			return nil, ErrLogConfig
		}
		name, kind := logYAMLField(key.Value)
		if name == "" {
			continue
		}
		if seen[name] {
			return nil, fmt.Errorf("%w: duplicate field %s", ErrLogConfig, name)
		}
		seen[name] = true
		node, err := resolveLogYAMLNode(value.Content[index+1])
		if err != nil || node.Kind != yaml.ScalarNode {
			return nil, fmt.Errorf("%w: scalar required for %s", ErrLogConfig, name)
		}
		copy := *node
		if node.Tag != "!!null" || kind == "required_text" {
			switch kind {
			case "text", "required_text":
				copy.Tag = "!!str"
			case "boolean":
				if node.Tag != "!!bool" {
					return nil, fmt.Errorf("%w: boolean required for %s", ErrLogConfig, name)
				}
			case "integer", "unsigned":
				if node.Tag != "!!int" {
					return nil, fmt.Errorf("%w: integer required for %s", ErrLogConfig, name)
				}
				if kind == "unsigned" {
					var number uint64
					if err := node.Decode(&number); err != nil {
						return nil, ErrInvalidSize
					}
					if number > 1<<63-1 {
						return nil, ErrSizeOverflow
					}
				}
			case "bytes":
				if node.Tag != "!!int" && node.Tag != "!!str" {
					return nil, ErrInvalidSize
				}
			}
		}
		normalized.Content = append(normalized.Content, &yaml.Node{
			Kind:  yaml.ScalarNode,
			Tag:   "!!str",
			Value: name,
		}, &copy)
	}
	return normalized, nil
}
