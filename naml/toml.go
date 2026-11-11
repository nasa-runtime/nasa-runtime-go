package naml

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"math"
	"unicode/utf8"

	"github.com/pelletier/go-toml/v2/unstable"
)

// TOMLDecoder 在有限语法预检后逐表达式构造配置树，可并发使用，使用后不可复制。
type TOMLDecoder struct {
	base *JSONDecoder
}

// NewTOMLDecoder 业务作用：固定 TOML 来源与构造预算，不授权文件或远端访问。
// 参数说明：
// - options：来源、读取次数、候选限额及显式字面键许可，Tokens限制预检词法单元。
// 返回：可复用解码器；非法预算拒绝，不读取来源或构造业务资源。
func NewTOMLDecoder(options DecodeOptions) (*TOMLDecoder, error) {
	base, err := newDocumentDecoder(options, "toml")
	if err != nil {
		return nil, err
	}
	return &TOMLDecoder{base: base}, nil
}

// Decode 业务作用：严格解析单份 TOML 映射，在候选分配前执行节点和路径预算。
// 参数说明：
// - ctx：预检、表达式和节点边界的取消与期限。
// - body：完整 UTF-8 来源，开头允许一个 BOM；调用期间不得并发修改。
// 返回：完整私有文档；失败不返回部分树，表达式文本留待 Resolver 求值。
func (d *TOMLDecoder) Decode(ctx context.Context, body []byte) (*ParsedDocument, error) {
	if d == nil || d.base == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	return d.decode(ctx, body, d.base.options)
}

// DecodeReader 业务作用：借用宿主来源完成有界读取，再执行相同 TOML 结构裁决。
// 参数说明：
// - ctx：读取前后及解析边界的取消；不能强行中断已阻塞的 Read。
// - source：宿主独占借出的入口，关闭责任仍属宿主。
// 返回：完整文档及实际读取计数；失败不重试、不回退、不关闭来源。
func (d *TOMLDecoder) DecodeReader(ctx context.Context, source io.Reader) (*ParsedDocument, error) {
	if d == nil || d.base == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	body, calls, err := d.base.readSource(ctx, source, d.base.options)
	if err != nil {
		return nil, err
	}
	document, err := d.Decode(ctx, body)
	if document != nil {
		document.report.SourceReads = calls
	}
	return document, err
}

// decode 业务作用：按本轮剩余预算预检语法并构造完整文档，不修改共享解码策略。
// 参数说明：
// - ctx：预检及节点构造边界的取消与期限。
// - body：本次来源原文，摘要包含 BOM 和空白。
// - options：已收紧的来源及候选预算，累计文本、路径和语法额度可以为零。
// 返回：完整映射或脱敏错误；后端材料和部分候选不对外发布。
func (d *TOMLDecoder) decode(ctx context.Context, body []byte, options DecodeOptions) (document *ParsedDocument, err error) {
	defer func() {
		d.base.observe(document, err)
	}()
	if ctx == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 后端位置使用 uint32；在其任何扫描和临时分配之前限制可表示的原文范围。
	if len(body) > options.SourceBytes || uint64(len(body)) > math.MaxUint32 {
		return nil, &ConfigError{kind: Limit}
	}
	text := bytes.TrimPrefix(body, []byte{0xef, 0xbb, 0xbf})
	if !utf8.Valid(text) {
		return nil, &ConfigError{kind: Encoding}
	}
	if len(bytes.TrimSpace(text)) == 0 {
		return nil, &ConfigError{kind: Format}
	}
	syntax, err := checkTOMLSyntax(ctx, text, options.Limits)
	if err != nil {
		return nil, err
	}
	state := tomlState{
		ctx:              ctx,
		limits:           options.Limits,
		allowLiteralKeys: options.AllowLiteralKeys,
		report: DocumentReport{
			SourceBytes: len(body),
			SyntaxNodes: syntax,
		},
	}
	root, err := state.table("", 0, "explicit")
	if err != nil {
		return nil, err
	}
	current := root
	var parser unstable.Parser
	parser.Reset(text)
	for parser.NextExpression() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		node := parser.Expression()
		switch node.Kind {
		case unstable.KeyValue:
			err = state.assign(current, node)
		case unstable.Table, unstable.ArrayTable:
			current, err = state.header(root, node)
		default:
			err = &ConfigError{kind: Format}
		}
		if err != nil {
			return nil, err
		}
	}
	if parser.Error() != nil {
		return nil, &ConfigError{kind: Format}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &ParsedDocument{
		tree:   root.tree,
		digest: sha256.Sum256(body),
		report: state.report,
	}, nil
}
