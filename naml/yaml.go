package naml

import (
	"bytes"
	"context"
	"crypto/sha256"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/go-openapi/go-yaml/ast"
	"github.com/go-openapi/go-yaml/parser"
	"github.com/go-openapi/go-yaml/token"
)

// YAMLDecoder 通过流式节点构造严格配置文档，可并发使用，使用后不可复制。
type YAMLDecoder struct {
	base *JSONDecoder
}

// NewYAMLDecoder 业务作用：固定 YAML 来源、结构和语法事件预算，不授权外部来源访问。
// 参数说明：
// - options：来源和结构限额及显式字面键许可，默认4MiB来源，Tokens约束包含键和属性包装的语法节点。
// 返回：独立解码器；非法限额拒绝，不读取正文或初始化资源。
func NewYAMLDecoder(options DecodeOptions) (*YAMLDecoder, error) {
	base, err := newDocumentDecoder(options, "yaml")
	if err != nil {
		return nil, err
	}
	return &YAMLDecoder{base: base}, nil
}

// Decode 业务作用：在语法回调中裁决类型、唯一键和预算，避免构造完整无约束中间树。
// 参数说明：
// - ctx：本次取消和期限，扫描节点与别名复制边界检查。
// - body：完整 UTF-8 来源，调用期间不可并发修改；开头允许一个 BOM。
// 返回：唯一完整映射文档；失败无部分结果，占位符留待 Resolver 求值。
func (d *YAMLDecoder) Decode(ctx context.Context, body []byte) (document *ParsedDocument, err error) {
	if d == nil || d.base == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	return d.decode(ctx, body, d.base.options)
}

// decode 业务作用：在本轮剩余总预算内流式解析 YAML，不修改共享解码器或建立逐文档日志门禁。
// 参数说明：
// - ctx：逐语法节点与别名复制边界检查的取消和期限。
// - body：宿主已经取得的完整来源原文。
// - options：不超过固定策略的本次预算，文本和路径可恰好耗尽为零。
// 返回：完整私有文档；任一预算、语法或取消失败丢弃候选。
func (d *YAMLDecoder) decode(ctx context.Context, body []byte, options DecodeOptions) (document *ParsedDocument, err error) {
	defer func() {
		d.base.observe(document, err)
	}()
	if ctx == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(body) > options.SourceBytes {
		return nil, &ConfigError{kind: Limit}
	}
	text := bytes.TrimPrefix(body, []byte{0xef, 0xbb, 0xbf})
	if !utf8.Valid(text) {
		return nil, &ConfigError{kind: Encoding}
	}
	state := yamlState{
		ctx:              ctx,
		limits:           options.Limits,
		allowLiteralKeys: options.AllowLiteralKeys,
		anchors:          make(map[string]yamlAnchor),
		directives:       make(map[int]bool),
		report: DocumentReport{
			SourceBytes: len(body),
		},
	}
	reader := parser.New(parser.WithOmitNodePaths())
	file, parseErr := reader.Walk(text, &state)
	// StopWalk 是预算与取消的真实停止信号，不能把正常停止返回值误判成文档完成。
	if state.err != nil {
		return nil, state.err
	}
	if parseErr != nil || file == nil || len(state.frames) != 0 || len(file.Docs)-len(state.directives) != 1 || !state.rootSet {
		return nil, &ConfigError{kind: Format}
	}
	tree, ok := state.root.(map[string]any)
	if !ok {
		return nil, &ConfigError{kind: Format}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &ParsedDocument{
		tree:   tree,
		digest: sha256.Sum256(body),
		report: state.report,
	}, nil
}

type yamlAnchor struct {
	value    any
	complete bool
}

type yamlFrame struct {
	path       string
	depth      int
	key        bool
	kind       string
	tag        string
	tagLine    int32
	anchor     string
	value      any
	childSet   bool
	reserved   bool
	pendingKey string
	pending    bool
}

type yamlState struct {
	ctx              context.Context
	limits           Limits
	allowLiteralKeys bool
	frames           []yamlFrame
	anchors          map[string]yamlAnchor
	directives       map[int]bool
	root             any
	rootSet          bool
	err              error
	report           DocumentReport
}

// Enter 业务作用：在解析器下降到子树之前限制事件和深度，并立即截断不允许的材料。
// 参数说明：
// - node：仅在当前回调期间有效的解析节点，不能作为持久身份保存。
// - cursor：当前语法位置，按深度匹配自己的独立帧。
// 返回：正常继续；发生失败时保存脱敏错误并要求解析器真正停止读取。
func (s *yamlState) Enter(node ast.Node, cursor parser.Cursor) error {
	if err := s.enter(node, cursor); err != nil {
		s.err = err
		return parser.StopWalk
	}
	if _, directive := node.(*ast.DirectiveNode); directive {
		return parser.SkipNode
	}
	return nil
}

// enter 业务作用：把短寿命语法节点转换成受预算保护的自有状态，不按复用节点指针建立关联。
// 参数说明：
// - node：当前语法节点。
// - cursor：当前深度、文档与键资格。
// 返回：本节点准备成功或明确拒绝，尚未把节点交付给宿主。
func (s *yamlState) enter(node ast.Node, cursor parser.Cursor) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.report.SyntaxNodes >= s.limits.Tokens || cursor.Depth() > s.limits.Depth*3 {
		return &ConfigError{kind: Limit}
	}
	s.report.SyntaxNodes++
	if _, directive := node.(*ast.DirectiveNode); directive {
		s.directives[cursor.Document()] = true
		return nil
	}
	frame, err := s.location(cursor)
	if err != nil {
		return err
	}
	switch current := node.(type) {
	case *ast.AnchorNode:
		if frame.key {
			return &ConfigError{kind: Unsupported}
		}
		name := current.Name.GetToken().Value
		if len(name) > 4096 {
			return &ConfigError{kind: Limit}
		}
		if err := s.text(len(name), frame.path); err != nil {
			return err
		}
		frame.kind, frame.anchor = "anchor", strings.Clone(name)
		// 新声明立即遮住旧同名锚点；未完整结束的定义不能授予别名读取资格。
		s.anchors[frame.anchor] = yamlAnchor{}
	case *ast.MappingKeyNode:
		if !frame.key {
			return &ConfigError{kind: Format}
		}
		frame.kind = "key"
	case *ast.TagNode:
		frame.tagLine = current.GetToken().Position.Line
		tag := ""
		if !current.Implicit {
			tag = strings.TrimPrefix(current.URI, "tag:yaml.org,2002:")
			if tag == current.URI || !validYAMLTag(tag) {
				return &ConfigError{kind: Unsupported}
			}
		}
		if tag == "map" || tag == "seq" {
			if frame.key {
				return &ConfigError{kind: Format}
			}
			frame.kind, frame.tag = "tag", tag
		} else {
			frame.kind, frame.tag = "tag_scalar", tag
			if !frame.key {
				if err := s.reserve(frame.path, frame.depth); err != nil {
					return err
				}
				frame.reserved = true
			}
		}
	case *ast.MappingNode:
		if frame.key {
			return &ConfigError{kind: Format}
		}
		if frame.tag != "" && frame.tag != "map" {
			return &ConfigError{kind: Unsupported}
		}
		// 同行的隐式块键不能被后端提升为整个映射的标签，避免改变声明目标。
		if frame.tagLine != 0 && frame.tagLine == current.GetToken().Position.Line && !current.IsFlowStyle {
			return &ConfigError{kind: Unsupported}
		}
		if err := s.reserve(frame.path, frame.depth); err != nil {
			return err
		}
		frame.kind, frame.value = "map", make(map[string]any)
	case *ast.SequenceNode:
		if frame.key {
			return &ConfigError{kind: Format}
		}
		if frame.tag != "" && frame.tag != "seq" {
			return &ConfigError{kind: Unsupported}
		}
		if err := s.reserve(frame.path, frame.depth); err != nil {
			return err
		}
		frame.kind, frame.value = "seq", make([]any, 0)
	case *ast.AliasNode:
		if frame.key {
			return &ConfigError{kind: Format}
		}
		anchor, exists := s.anchors[current.Value.GetToken().Value]
		// 只允许读取已完整声明的锚点，不沿解析器的图指针递归进入活动定义。
		if !exists || !anchor.complete {
			return &ConfigError{kind: Cycle}
		}
		frame.kind = "scalar"
		frame.value, err = s.copy(anchor.value, frame.path, frame.depth)
	default:
		frame.kind = "scalar"
		frame.value, err = s.scalar(node, frame.tag, frame)
	}
	if err != nil {
		return err
	}
	s.frames = append(s.frames, frame)
	return nil
}

// location 业务作用：由自有父帧计算字段身份，禁止多余根、重复值或错误键位置进入候选。
// 参数说明：
// - cursor：当前解析位置。
// 返回：尚无值的帧，包装属性沿用业务路径而不创建伪字段。
func (s *yamlState) location(cursor parser.Cursor) (yamlFrame, error) {
	frame := yamlFrame{key: cursor.IsKey()}
	if len(s.frames) == 0 {
		if !cursor.IsRoot() || s.rootSet || frame.key {
			return frame, &ConfigError{kind: Format}
		}
		return frame, nil
	}
	if cursor.Depth() != len(s.frames) {
		return frame, &ConfigError{kind: Format}
	}
	parent := &s.frames[len(s.frames)-1]
	frame.path, frame.depth = parent.path, parent.depth
	switch parent.kind {
	case "map":
		if frame.key {
			if parent.pending {
				return frame, &ConfigError{kind: Format}
			}
		} else {
			if !parent.pending {
				return frame, &ConfigError{kind: Format}
			}
			frame.path, frame.depth = fieldPath(parent.path, parent.pendingKey), parent.depth+1
		}
	case "seq":
		if frame.key {
			return frame, &ConfigError{kind: Format}
		}
		frame.path, frame.depth = parent.path+"["+strconv.Itoa(len(parent.value.([]any)))+"]", parent.depth+1
	case "anchor", "tag", "tag_scalar", "key":
		if parent.childSet {
			return frame, &ConfigError{kind: Format}
		}
		frame.key = parent.key
		frame.tag, frame.reserved = parent.tag, parent.reserved
		if parent.kind == "tag" || parent.kind == "tag_scalar" {
			frame.tagLine = parent.tagLine
		}
	default:
		return frame, &ConfigError{kind: Format}
	}
	return frame, nil
}

// Leave 业务作用：子树完整结束后才发布给父帧或锚点表，不保留解析器节点引用。
// 参数说明：
// - node：当前结束节点，仅由回调协议提供，不保存其身份。
// - cursor：必须与自有栈顶深度一致。
// 返回：完整归并继续；不完整结构保存固定错误并立即停止解析。
func (s *yamlState) Leave(node ast.Node, cursor parser.Closing) error {
	if len(s.frames) > 0 && s.frames[len(s.frames)-1].kind == "tag_scalar" && !s.frames[len(s.frames)-1].childSet {
		frame := &s.frames[len(s.frames)-1]
		tagged, ok := node.(*ast.TagNode)
		if !ok {
			s.err = &ConfigError{kind: Format}
			return parser.StopWalk
		}
		// 标量标签的原值只在结束回调完整可用；节点容量已在进入时预约。
		value, err := s.scalar(tagged.Value, frame.tag, *frame)
		if err != nil {
			s.err = err
			return parser.StopWalk
		}
		frame.value = value
	}
	if err := s.leave(cursor.Depth()); err != nil {
		s.err = err
		return parser.StopWalk
	}
	return nil
}

// leave 业务作用：将完整节点交给唯一父位置，锚点共享内部不可变子树而别名获得独立副本。
// 参数说明：
// - depth：当前语法结束深度。
// 返回：归并成功或固定结构错误；任何失败均不会返回半份文档。
func (s *yamlState) leave(depth int) error {
	if len(s.frames) == 0 || depth != len(s.frames)-1 {
		return &ConfigError{kind: Format}
	}
	frame := s.frames[depth]
	s.frames = s.frames[:depth]
	if frame.pending || (frame.kind == "anchor" || frame.kind == "tag" || frame.kind == "key") && !frame.childSet {
		return &ConfigError{kind: Format}
	}
	if frame.kind == "tag" {
		_, mapping := frame.value.(map[string]any)
		_, sequence := frame.value.([]any)
		if frame.tag == "map" && !mapping || frame.tag == "seq" && !sequence {
			return &ConfigError{kind: Unsupported}
		}
	}
	if frame.kind == "anchor" {
		s.anchors[frame.anchor] = yamlAnchor{
			value:    frame.value,
			complete: true,
		}
	}
	if depth == 0 {
		s.root, s.rootSet = frame.value, true
		return nil
	}
	parent := &s.frames[depth-1]
	switch parent.kind {
	case "map":
		mapping := parent.value.(map[string]any)
		if frame.key {
			key, ok := frame.value.(string)
			if !ok {
				return &ConfigError{kind: Format}
			}
			if _, exists := mapping[key]; exists {
				return &ConfigError{kind: Duplicate}
			}
			parent.pendingKey, parent.pending = key, true
		} else {
			mapping[parent.pendingKey] = frame.value
			parent.pendingKey, parent.pending = "", false
		}
	case "seq":
		parent.value = append(parent.value.([]any), frame.value)
	default:
		parent.value, parent.childSet = frame.value, true
	}
	return nil
}

// scalar 业务作用：在文本复制与数字转换之前计费，并拒绝非字符串键和隐式合并键。
// 参数说明：
// - node：当前标量，值必须在回调内读取。
// - tag：已验证的显式核心类型，空值表示隐式类型。
// - frame：字段路径、深度和键资格。
// 返回：自有标量或固定错误，不保留扫描器复用缓冲。
func (s *yamlState) scalar(node ast.Node, tag string, frame yamlFrame) (any, error) {
	textual, ok := node.(ast.ScalarNode)
	if !ok || node == nil {
		return nil, &ConfigError{kind: Format}
	}
	text := textual.Text()
	quoted := node.GetToken().Type == token.SingleQuoteType || node.GetToken().Type == token.DoubleQuoteType
	if _, block := node.(*ast.LiteralNode); block {
		quoted = true
	}
	if !frame.key && !frame.reserved {
		if err := s.reserve(frame.path, frame.depth); err != nil {
			return nil, err
		}
	}
	if err := s.text(len(text), frame.path); err != nil {
		return nil, err
	}
	if frame.key && text == "<<" && !quoted && tag != "str" {
		return nil, &ConfigError{kind: Unsupported}
	}
	value, err := yamlScalar(text, quoted, tag)
	if err != nil {
		return nil, err
	}
	if frame.key {
		key, ok := value.(string)
		if !ok {
			return nil, &ConfigError{kind: Format}
		}
		// 标量键保持原样，点和方括号不取得路径展开权限。
		if key == "" || !s.allowLiteralKeys && strings.ContainsAny(key, ".[]") || strings.ContainsFunc(key, unicode.IsControl) {
			return nil, &ConfigError{kind: Invalid}
		}
		if len(key) > 4096 {
			return nil, &ConfigError{kind: Limit}
		}
	}
	return value, nil
}

// reserve 业务作用：在候选容器和别名副本分配前预约节点及路径容量。
// 参数说明：
// - path：节点的规范化业务路径。
// - depth：当前业务树深度。
// 返回：预算内计费；取消或超限不继续构造。
func (s *yamlState) reserve(path string, depth int) error {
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

// text 业务作用：统一约束键、标量、锚点名称和别名副本的文本成本。
// 参数说明：
// - amount：准备保留或转换的 UTF-8 字节数。
// - path：相关业务路径。
// 返回：预算内计费，超限不复制或转换文本。
func (s *yamlState) text(amount int, path string) error {
	if amount > s.limits.StringBytes || amount > s.limits.TextBytes-s.report.TextBytes {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	s.report.TextBytes += amount
	return nil
}

// copy 业务作用：逐节点预约别名展开成本，不把共享可变容器交给不同字段。
// 参数说明：
// - value：已经完整结束的内部不可变锚点值。
// - path：别名使用位置的业务路径。
// - depth：该位置的业务深度。
// 返回：独立子树或错误；指数展开在继续分配前受预算拒绝。
func (s *yamlState) copy(value any, path string, depth int) (any, error) {
	if err := s.reserve(path, depth); err != nil {
		return nil, err
	}
	switch current := value.(type) {
	case map[string]any:
		result := make(map[string]any)
		for key, item := range current {
			if err := s.text(len(key), path); err != nil {
				return nil, err
			}
			child, err := s.copy(item, fieldPath(path, key), depth+1)
			if err != nil {
				return nil, err
			}
			result[key] = child
		}
		return result, nil
	case []any:
		result := make([]any, 0)
		for index, item := range current {
			child, err := s.copy(item, path+"["+strconv.Itoa(index)+"]", depth+1)
			if err != nil {
				return nil, err
			}
			result = append(result, child)
		}
		return result, nil
	default:
		text := "null"
		if value != nil {
			text, _ = scalarText(value)
		}
		if err := s.text(len(text), path); err != nil {
			return nil, err
		}
		return value, nil
	}
}

// validYAMLTag 业务作用：只允许明确的 YAML 核心类型，不把外部标签名称变成加载能力。
// 参数说明：
// - tag：已经去除标准 URI 前缀的类型名。
// 返回：七种核心类型为 true，其它标签拒绝。
func validYAMLTag(tag string) bool {
	switch tag {
	case "str", "int", "bool", "null", "float", "map", "seq":
		return true
	default:
		return false
	}
}
