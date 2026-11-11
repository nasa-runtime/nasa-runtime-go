package naml

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// DecodeOptions 固定单份来源的解码预算；不读取文件或自行扩大输入权限。
type DecodeOptions struct {
	// AllowLiteralKeys 显式保留含点或方括号的原样键；默认拒绝，不改变空键、控制字符和编码门禁。
	AllowLiteralKeys bool
	// SourceBytes 为单份原始正文上限，零值使用4MiB，负值拒绝。
	SourceBytes int
	// ReadCalls 是 Reader 入口的调用次数上限，零值使用65536，负值拒绝。
	ReadCalls int
	// Limits 复用树预算；Tokens 约束 YAML 语法回调或 TOML 预检单元，其它表达式限额留待 Resolver 使用。
	Limits Limits
}

// DocumentReport 只记录原始字节和已构造树规模，不含来源名称、正文或摘要。
type DocumentReport struct {
	// SyntaxNodes 是 YAML 语法回调或 TOML 预检词法单元数量；JSON 解码为零。
	SyntaxNodes int
	// SourceReads 是 Reader 入口真实调用次数，直接Decode字节时为零。
	SourceReads int
	SourceBytes int
	Nodes       int
	TextBytes   int
	PathBytes   int
}

// ParsedDocument 保存未求值的完整私有树；默认格式化不展示材料。
type ParsedDocument struct {
	tree   map[string]any
	digest [32]byte
	report DocumentReport
}

// JSONDecoder 可并发解码独立正文，使用后不可复制，不取得来源关闭权或应用发布权。
type JSONDecoder struct {
	options    DecodeOptions
	id         uint64
	format     string
	faults     [len(configErrorKinds) + 3]nalog.EventGate
	readFaults [6]nalog.EventGate
}

var decoderConfigFault nalog.EventGate

// NewJSONDecoder 业务作用：在接收来源正文前固定 JSON 结构与内存预算。
// 参数说明：
// - options：来源字节、树预算及显式字面键许可；零值使用默认预算和严格键模式。
// 返回：独立解码器；非法限额不创建解码器，不执行来源 I/O。
func NewJSONDecoder(options DecodeOptions) (*JSONDecoder, error) {
	return newDocumentDecoder(options, "json")
}

// newDocumentDecoder 业务作用：为各固定文档格式准备一致预算和有限事件来源。
// 参数说明：
// - options：宿主声明的来源、结构限额和固定键模式。
// - format：内部固定的格式名称，不来自正文。
// 返回：已冻结策略的观测与解码状态；非法预算拒绝。
func newDocumentDecoder(options DecodeOptions, format string) (*JSONDecoder, error) {
	if options.SourceBytes == 0 {
		options.SourceBytes = 4 << 20
	}
	if options.ReadCalls == 0 {
		options.ReadCalls = 65536
	}
	if options.SourceBytes < 0 || options.ReadCalls < 0 || !prepareLimits(&options.Limits) {
		if decision := decoderConfigFault.Failure(); decision.Emit {
			configLogger.Error("configuration decoder rejected", "operation", "decoder_config", "reason", "invalid_limits", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, &ConfigError{kind: Invalid}
	}
	result := &JSONDecoder{
		options: options,
		id:      configSequence.Add(1),
		format:  format,
	}
	if decision := decoderConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration decoder observed valid", "owner_id", result.id, "operation", "decoder_config", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration decoder prepared", "owner_id", result.id, "operation", "decoder_prepare", "format", format)
	return result, nil
}

// Decode 业务作用：逐节点构造严格 JSON 文档，在重复键信息丢失前拒绝冲突。
// 参数说明：
// - ctx：本次解码的取消和期限，在扫描和节点边界检查。
// - body：已取得的完整来源；调用期间不可并发修改，允许开头一个 UTF-8 BOM。
// 返回：唯一完整映射文档；编码、语法、重复键和预算失败不返回部分树，不解释占位符。
func (d *JSONDecoder) Decode(ctx context.Context, body []byte) (document *ParsedDocument, err error) {
	if d == nil || d.options.SourceBytes <= 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	return d.decode(ctx, body, d.options)
}

// decode 业务作用：使用本次剩余预算解码 JSON，固定观测来源不随每份文档扩张。
// 参数说明：
// - ctx：本次调用的取消和期限。
// - body：已取得且受来源容量约束的完整原文。
// - options：不超过解码器固定上限的本次预算，累计文本和路径可恰好耗尽为零。
// 返回：完整文档或脱敏错误，不修改解码器的共享策略。
func (d *JSONDecoder) decode(ctx context.Context, body []byte, options DecodeOptions) (document *ParsedDocument, err error) {
	defer func() {
		d.observe(document, err)
	}()
	value, report, err := decodeJSONValue(ctx, body, options, "", 0)
	if err != nil {
		return nil, err
	}
	tree, ok := value.(map[string]any)
	if !ok {
		return nil, &ConfigError{kind: Format}
	}
	return &ParsedDocument{
		tree:   tree,
		digest: sha256.Sum256(body),
		report: report,
	}, nil
}

// decodeJSONValue 业务作用：让完整文档与结构化环境值共享严格 JSON 裁决，按实际目标路径计费。
// 参数说明：
// - ctx：扫描和节点边界的取消与期限。
// - body：已经受宿主来源权限约束的完整原文。
// - options：本次剩余字节与树预算，不修改共享策略。
// - path：结果节点在完整配置中的真实路径。
// - depth：结果节点在完整配置中的深度，文档根为零。
// 返回：单个完整 JSON 值与实际解析成本；根类型由调用入口进一步约束，失败不交付部分值。
func decodeJSONValue(ctx context.Context, body []byte, options DecodeOptions, path string, depth int) (any, DocumentReport, error) {
	if ctx == nil {
		return nil, DocumentReport{}, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, DocumentReport{}, err
	}
	// 在 UTF-8 扫描和标准库 token 缓冲之前限制原文，候选不得借解析扩张来源权限。
	if len(body) > options.SourceBytes {
		return nil, DocumentReport{}, &ConfigError{kind: Limit}
	}
	text := bytes.TrimPrefix(body, []byte{0xef, 0xbb, 0xbf})
	if !utf8.Valid(text) {
		return nil, DocumentReport{}, &ConfigError{kind: Encoding}
	}
	if err := validateJSONSurrogates(ctx, text); err != nil {
		return nil, DocumentReport{}, err
	}
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	state := jsonState{
		ctx:              ctx,
		decoder:          decoder,
		limits:           options.Limits,
		allowLiteralKeys: options.AllowLiteralKeys,
		report: DocumentReport{
			SourceBytes: len(body),
		},
	}
	value, err := state.value(path, depth)
	if err != nil {
		return nil, DocumentReport{}, err
	}
	// 只允许一个文档；不能忽略尾部材料后把部分正文当成完整候选。
	if _, err := decoder.Token(); err != io.EOF {
		return nil, DocumentReport{}, &ConfigError{kind: Format}
	}
	if err := ctx.Err(); err != nil {
		return nil, DocumentReport{}, err
	}
	return value, state.report, nil
}

type jsonState struct {
	ctx              context.Context
	decoder          *json.Decoder
	limits           Limits
	allowLiteralKeys bool
	report           DocumentReport
}

// value 业务作用：在分配候选节点前预约树和路径预算，防止宽数组或深层对象绕过限制。
// 参数说明：
// - path：当前规范化字段路径，仅用于显式错误定位。
// - depth：根为零的节点深度。
// 返回：完整节点；任何子节点失败都丢弃当前候选。
func (s *jsonState) value(path string, depth int) (any, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	l := s.limits
	if depth > l.Depth || s.report.Nodes >= l.Nodes || len(path) > 4096 || len(path) > l.PathBytes-s.report.PathBytes {
		return nil, &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	s.report.Nodes++
	s.report.PathBytes += len(path)
	token, err := s.decoder.Token()
	if err != nil {
		return nil, &ConfigError{
			kind: Format,
			path: path,
		}
	}
	if delimiter, ok := token.(json.Delim); ok {
		switch delimiter {
		case '{':
			return s.mapping(path, depth)
		case '[':
			result := make([]any, 0)
			for s.decoder.More() {
				value, err := s.value(path+"["+strconv.Itoa(len(result))+"]", depth+1)
				if err != nil {
					return nil, err
				}
				result = append(result, value)
			}
			if err := s.end(']'); err != nil {
				return nil, err
			}
			return result, nil
		default:
			return nil, &ConfigError{kind: Format}
		}
	}
	text := "null"
	if number, ok := token.(json.Number); ok {
		text = string(number)
	} else if token != nil {
		text, err = scalarText(token)
		if err != nil {
			return nil, &ConfigError{kind: Format}
		}
	}
	if err := s.charge(len(text), path); err != nil {
		return nil, err
	}
	if _, ok := token.(string); ok {
		return token, nil
	}
	value, err := normalizeScalar(token)
	if err != nil {
		return nil, &ConfigError{
			kind: Format,
			path: path,
		}
	}
	return value, nil
}

// mapping 业务作用：按解码后的确切名称校验键，重复声明不得由后值覆盖。
// 参数说明：
// - path：父映射的规范化字段路径。
// - depth：父节点深度，子值继续递增。
// 返回：唯一键映射；名称、重复或子值失败拒绝整个文档。
func (s *jsonState) mapping(path string, depth int) (map[string]any, error) {
	result := make(map[string]any)
	for s.decoder.More() {
		if err := s.ctx.Err(); err != nil {
			return nil, err
		}
		token, err := s.decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, &ConfigError{kind: Format}
		}
		if len(key) > 4096 {
			return nil, &ConfigError{kind: Limit}
		}
		// 对象键按解码后原样去重，标点只改变路径表示，不拆分为嵌套字段。
		if key == "" || !s.allowLiteralKeys && strings.ContainsAny(key, ".[]") || strings.ContainsFunc(key, unicode.IsControl) {
			return nil, &ConfigError{
				kind: Invalid,
				path: path,
			}
		}
		if err := s.charge(len(key), path); err != nil {
			return nil, err
		}
		child := fieldPath(path, key)
		// 先裁决名称唯一性，不能为将被丢弃的重复值执行后续构造。
		if _, exists := result[key]; exists {
			return nil, &ConfigError{
				kind: Duplicate,
				path: child,
			}
		}
		value, err := s.value(child, depth+1)
		if err != nil {
			return nil, err
		}
		result[key] = value
	}
	if err := s.end('}'); err != nil {
		return nil, err
	}
	return result, nil
}

// charge 业务作用：在标量进入候选或执行数字转换前约束单项与累计文本成本。
// 参数说明：
// - amount：当前文本的 UTF-8 字节数，数字按原始 token 计费。
// - path：当前字段或键所属映射的身份。
// 返回：预算内累积计数，超限明确拒绝。
func (s *jsonState) charge(amount int, path string) error {
	if amount > s.limits.StringBytes || amount > s.limits.TextBytes-s.report.TextBytes {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	s.report.TextBytes += amount
	return nil
}

// end 业务作用：确认容器确实闭合，截断输入不能以已解析部分成功结束。
// 参数说明：
// - delimiter：当前容器要求的结束符。
// 返回：闭合一致时成功，其它语法或结束错误统一返回 Format。
func (s *jsonState) end(delimiter json.Delim) error {
	token, err := s.decoder.Token()
	if err != nil || token != delimiter {
		return &ConfigError{kind: Format}
	}
	return nil
}

// validateJSONSurrogates 业务作用：拒绝孤立 UTF-16 surrogate，避免标准库以替代字符悄悄改变名称或密钥材料。
// 参数说明：
// - ctx：本次扫描取消与期限。
// - body：已验证 UTF-8 的完整 JSON 正文。
// 返回：转义对完整时成功；其它 JSON 语法留给 token 解码器校验。
func validateJSONSurrogates(ctx context.Context, body []byte) error {
	quoted := false
	for index := 0; index < len(body); index++ {
		if index%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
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
		code, ok := hexQuad(body, index+1)
		if !ok {
			return &ConfigError{kind: Format}
		}
		index += 4
		if code >= 0xdc00 && code <= 0xdfff {
			return &ConfigError{kind: Format}
		}
		if code >= 0xd800 && code <= 0xdbff {
			if index+2 >= len(body) || body[index+1] != '\\' || body[index+2] != 'u' {
				return &ConfigError{kind: Format}
			}
			low, ok := hexQuad(body, index+3)
			if !ok || low < 0xdc00 || low > 0xdfff {
				return &ConfigError{kind: Format}
			}
			index += 6
		}
	}
	return nil
}

// hexQuad 业务作用：只读取固定四位转义码，不分配与正文长度相关的辅助缓冲。
// 参数说明：
// - body：原始正文。
// - offset：四位十六进制开始位置。
// 返回：有效码点单元和 true；不足四位或非十六进制返回 false。
func hexQuad(body []byte, offset int) (uint16, bool) {
	if offset > len(body)-4 {
		return 0, false
	}
	var value uint16
	for _, b := range body[offset : offset+4] {
		value <<= 4
		switch {
		case b >= '0' && b <= '9':
			value |= uint16(b - '0')
		case b >= 'a' && b <= 'f':
			value |= uint16(b-'a') + 10
		case b >= 'A' && b <= 'F':
			value |= uint16(b-'A') + 10
		default:
			return 0, false
		}
	}
	return value, true
}

// Tree 业务作用：交付独立的未求值配置容器，不把文档内部修改权交给调用者。
// 参数说明: 无。
// 返回：完整树副本，字段和值可能敏感，由调用方保护。
func (d *ParsedDocument) Tree() map[string]any {
	return copyValue(d.tree).(map[string]any)
}

// Digest 业务作用：让宿主关联同一份原始来源，保留 BOM 和空白变化的区别。
// 参数说明: 无。
// 返回：完整原文的 SHA-256 副本，不代表语义摘要、真实性证明或发布版本。
func (d *ParsedDocument) Digest() [32]byte {
	return d.digest
}

// Report 业务作用：提供不含来源材料的解码规模。
// 参数说明: 无。
// 返回：原文字节及已构造树的计费摘要。
func (d *ParsedDocument) Report() DocumentReport {
	return d.report
}

// String 业务作用：阻止普通格式化泄漏文档原值或内容指纹。
// 参数说明: 无。
// 返回：仅字节与节点规模。
func (d ParsedDocument) String() string {
	return fmt.Sprintf("naml.ParsedDocument{bytes:%d,nodes:%d}", d.report.SourceBytes, d.report.Nodes)
}

// GoString 业务作用：让详细格式化保持相同的文档材料保护边界。
// 参数说明: 无。
// 返回：仅规模描述。
func (d ParsedDocument) GoString() string {
	return d.String()
}

// LogValue 业务作用：使结构化输出只观察文档规模。
// 参数说明: 无。
// 返回：不含字段、值和摘要的属性组。
func (d ParsedDocument) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("source_bytes", d.report.SourceBytes), slog.Int("nodes", d.report.Nodes))
}

// observe 业务作用：以固定错误来源观察来源解码拒绝、恢复与完整结果。
// 参数说明：
// - document：已完成文档，失败时为空。
// - err：解码阶段结果。
// 返回：所有输出在无控制锁状态下完成，不输出来源身份或内容；调用保留日志责任。
func (d *JSONDecoder) observe(document *ParsedDocument, err error) {
	// 异常退出没有完整文档，不能在终态观察时覆盖原有 panic 或 Goexit。
	if document == nil && err == nil {
		if decision := d.faults[len(configErrorKinds)+2].Failure(); decision.Emit {
			configLogger.Error("configuration document interrupted", "owner_id", d.id, "operation", "decode_reject", "format", d.format, "reason", "abnormal_exit", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if err != nil {
		index, reason, level := classifyFailure(err)
		if decision := d.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration document rejected", "owner_id", d.id, "operation", "decode_reject", "format", d.format, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range d.faults {
		if decision := d.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration document observed valid", "owner_id", d.id, "operation", "decode_recovered", "format", d.format, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration document decoded", "owner_id", d.id, "operation", "decode_complete", "format", d.format, "source_bytes", document.report.SourceBytes, "nodes", document.report.Nodes)
}
