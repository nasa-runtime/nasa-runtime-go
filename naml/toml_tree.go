package naml

import (
	"context"
	"strconv"
	"strings"
	"unicode"

	"github.com/pelletier/go-toml/v2/unstable"
)

type tomlTable struct {
	tree    map[string]any
	entries map[string]*tomlEntry
	path    string
	depth   int
	mode    string
}

type tomlEntry struct {
	table  *tomlTable
	tables []*tomlTable
}

type tomlState struct {
	ctx              context.Context
	limits           Limits
	allowLiteralKeys bool
	report           DocumentReport
}

// reserve 业务作用：在 TOML 候选节点分配前预约实际路径和深度预算。
// 参数说明：
// - path：含实际表数组索引的节点位置。
// - depth：根为零的候选深度。
// 返回：预算内计费；取消或超限停止构造。
func (s *tomlState) reserve(path string, depth int) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if depth > s.limits.Depth || s.report.Nodes >= s.limits.Nodes || len(path) > 4096 || len(path) > s.limits.PathBytes-s.report.PathBytes {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	s.report.Nodes++
	s.report.PathBytes += len(path)
	return nil
}

// text 业务作用：在保存键、标量或转换原文前限制单项和累计文本。
// 参数说明：
// - amount：本次文本成本。
// - path：相关候选路径。
// 返回：预算内累计计费；超额不继续复制或转换。
func (s *tomlState) text(amount int, path string) error {
	if amount > s.limits.StringBytes || amount > s.limits.TextBytes-s.report.TextBytes {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	s.report.TextBytes += amount
	return nil
}

// table 业务作用：建立有限私有映射并记录其声明资格，避免后续覆盖已经封闭的表。
// 参数说明：
// - path：新映射的位置。
// - depth：新映射的实际深度。
// - mode：内部固定的 implicit、dotted、explicit 或 inline 声明类型。
// 返回：已预约容量的空映射；失败不创建节点。
func (s *tomlState) table(path string, depth int, mode string) (*tomlTable, error) {
	if err := s.reserve(path, depth); err != nil {
		return nil, err
	}
	return &tomlTable{
		tree:    make(map[string]any),
		entries: make(map[string]*tomlEntry),
		path:    path,
		depth:   depth,
		mode:    mode,
	}, nil
}

// keys 业务作用：在后端节点失效前提取有限且可无歧义寻址的键序列。
// 参数说明：
// - node：当前表头或赋值表达式，仅本次后端迭代有效。
// 返回：逐段原样键文本；空键、控制字符和过长序列拒绝，字面路径标点沿规范选择器寻址。
func (s *tomlState) keys(node *unstable.Node) ([]string, error) {
	var keys []string
	iterator := node.Key()
	for iterator.Next() {
		if err := s.ctx.Err(); err != nil {
			return nil, err
		}
		data := iterator.Node().Data
		if len(data) > 4096 || len(keys) >= s.limits.Depth {
			return nil, &ConfigError{kind: Limit}
		}
		// 每次声明都先计费再复制键，包括复用既有父表的路径段。
		if err := s.text(len(data), ""); err != nil {
			return nil, err
		}
		name := string(data)
		// 后端已经区分点分语法与引号键，这里保留每段原文，不再按标点拆分。
		if name == "" || !s.allowLiteralKeys && strings.ContainsAny(name, ".[]") || strings.ContainsFunc(name, unicode.IsControl) {
			return nil, &ConfigError{kind: Invalid}
		}
		keys = append(keys, name)
	}
	if len(keys) == 0 {
		return nil, &ConfigError{kind: Format}
	}
	return keys, nil
}

// parent 业务作用：按声明上下文寻找父表，表数组表头只进入最近一项，禁止扩展封闭内联表。
// 参数说明：
// - table：全局根或当前赋值所属表。
// - keys：不含最终字段的路径段。
// - header：true 表示全局表头寻址，允许进入表数组最近一项。
// 返回：可写父表；类型冲突和已封闭内联表直接拒绝，不替换已有值。
func (s *tomlState) parent(table *tomlTable, keys []string, header bool) (*tomlTable, error) {
	for _, key := range keys {
		if err := s.ctx.Err(); err != nil {
			return nil, err
		}
		entry, exists := table.entries[key]
		if exists {
			if entry.table != nil && entry.table.mode != "inline" {
				if !header {
					// 点分赋值不能重开表头已经定义的子表；首次用于赋值的隐式表从此属于点分定义。
					if entry.table.mode == "explicit" {
						return nil, &ConfigError{kind: Format}
					}
					entry.table.mode = "dotted"
				}
				table = entry.table
				continue
			}
			if header && len(entry.tables) > 0 {
				table = entry.tables[len(entry.tables)-1]
				continue
			}
			// 声明不能把标量、普通数组或封闭表提升为可扩展配置命名空间。
			return nil, &ConfigError{kind: Format}
		}
		mode := "dotted"
		if header {
			mode = "implicit"
		}
		child, err := s.table(fieldPath(table.path, key), table.depth+1, mode)
		if err != nil {
			return nil, err
		}
		table.entries[key] = &tomlEntry{table: child}
		table.tree[key] = child.tree
		table = child
	}
	return table, nil
}

// header 业务作用：裁决显式表与表数组声明，只有隐式父表可被补充定义一次。
// 参数说明：
// - root：本轮私有根表，所有表头从这里寻址。
// - node：当前表头，不含任何配置值副作用。
// 返回：后续赋值所属的新表或已有隐式表；重复或冲突返回 Format。
func (s *tomlState) header(root *tomlTable, node *unstable.Node) (*tomlTable, error) {
	keys, err := s.keys(node)
	if err != nil {
		return nil, err
	}
	parent, err := s.parent(root, keys[:len(keys)-1], true)
	if err != nil {
		return nil, err
	}
	key := keys[len(keys)-1]
	path, depth := fieldPath(parent.path, key), parent.depth+1
	entry, exists := parent.entries[key]
	if node.Kind == unstable.Table {
		if exists {
			// dotted 与 explicit 已有定义，不能借另一种语法重复声明同一表。
			if entry.table == nil || entry.table.mode != "implicit" {
				return nil, &ConfigError{kind: Format}
			}
			entry.table.mode = "explicit"
			return entry.table, nil
		}
		child, err := s.table(path, depth, "explicit")
		if err != nil {
			return nil, err
		}
		parent.entries[key] = &tomlEntry{table: child}
		parent.tree[key] = child.tree
		return child, nil
	}
	if exists && len(entry.tables) == 0 {
		return nil, &ConfigError{kind: Format}
	}
	if !exists {
		if err := s.reserve(path, depth); err != nil {
			return nil, err
		}
		entry = &tomlEntry{}
		parent.entries[key] = entry
		parent.tree[key] = make([]any, 0)
	}
	child, err := s.table(path+"["+strconv.Itoa(len(entry.tables))+"]", depth+1, "explicit")
	if err != nil {
		return nil, err
	}
	entry.tables = append(entry.tables, child)
	parent.tree[key] = append(parent.tree[key].([]any), child.tree)
	return child, nil
}

// assign 业务作用：向当前表写入唯一字段，先拒绝重复身份再解析其值。
// 参数说明：
// - current：当前私有表，可能是尚未封闭的内联表。
// - node：后端完整赋值表达式，键值引用仅当前迭代有效。
// 返回：字段完整构造后加入候选；重复、类型冲突和容量失败不覆盖已有字段。
func (s *tomlState) assign(current *tomlTable, node *unstable.Node) error {
	keys, err := s.keys(node)
	if err != nil {
		return err
	}
	parent, err := s.parent(current, keys[:len(keys)-1], false)
	if err != nil {
		return err
	}
	key := keys[len(keys)-1]
	if _, exists := parent.entries[key]; exists {
		return &ConfigError{kind: Format}
	}
	value, table, err := s.value(node.Value(), fieldPath(parent.path, key), parent.depth+1)
	if err != nil {
		return err
	}
	parent.tree[key] = value
	parent.entries[key] = &tomlEntry{table: table}
	return nil
}

// value 业务作用：逐节点转换后端临时值，所有容器和标量先预约候选预算。
// 参数说明：
// - node：仅当前表达式期间有效的后端值。
// - path：实际目标路径，包含表数组下标。
// - depth：实际目标深度。
// 返回：独立值及内联表声明信息；其它值不授予表扩展权限。
func (s *tomlState) value(node *unstable.Node, path string, depth int) (any, *tomlTable, error) {
	if node.Kind == unstable.InlineTable {
		table, err := s.table(path, depth, "inline")
		if err != nil {
			return nil, nil, err
		}
		children := node.Children()
		for children.Next() {
			if err := s.assign(table, children.Node()); err != nil {
				return nil, nil, err
			}
		}
		return table.tree, table, nil
	}
	if err := s.reserve(path, depth); err != nil {
		return nil, nil, err
	}
	if node.Kind == unstable.Array {
		values := make([]any, 0)
		children := node.Children()
		for children.Next() {
			value, _, err := s.value(children.Node(), path+"["+strconv.Itoa(len(values))+"]", depth+1)
			if err != nil {
				return nil, nil, err
			}
			values = append(values, value)
		}
		return values, nil, nil
	}
	if err := s.text(len(node.Data), path); err != nil {
		return nil, nil, err
	}
	var value any
	var err error
	switch node.Kind {
	case unstable.String:
		value = string(node.Data)
	case unstable.Bool:
		value = string(node.Data) == "true"
	case unstable.Integer, unstable.Float:
		value, err = tomlNumber(string(node.Data), node.Kind == unstable.Float)
	case unstable.LocalDate, unstable.LocalTime, unstable.LocalDateTime, unstable.DateTime:
		var text string
		text, err = tomlDateTime(string(node.Data))
		if err == nil {
			const key = "$__toml_private_datetime"
			if err = s.text(len(key), path); err == nil {
				err = s.text(len(text), path)
			}
			if err == nil {
				err = s.reserve(fieldPath(path, key), depth+1)
			}
			if err == nil {
				value = map[string]any{key: text}
			}
		}
	default:
		err = &ConfigError{kind: Format}
	}
	if configured, ok := err.(*ConfigError); ok && configured.path == "" {
		err = &ConfigError{
			kind: configured.kind,
			path: path,
		}
	}
	return value, nil, err
}
