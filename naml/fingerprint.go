package naml

import (
	"context"
	"crypto/sha256"
	"hash"
	"log/slog"
	"sort"

	"nasa/nalog"
)

// FingerprintOptions 限制值身份编码的工作量，各零值使用默认；不由配置正文提供。
type FingerprintOptions struct {
	// Bytes 默认32MiB，计入确定 JSON 编码的全部标点、键、转义和值。
	Bytes int
	// Nodes 默认100000，包含每个容器及标量，不包含单独的对象键。
	Nodes int
	// Depth 默认64，根深度为0，最大256。
	Depth int
	// SortWork 默认8Mi，累计键排序比较的保守字节跨度，不是运行耗时上限。
	SortWork int
}

// FingerprintReport 仅描述编码规模，不包含原始值、来源或摘要。
type FingerprintReport struct {
	Bytes    int
	Nodes    int
	SortWork int
}

// ValueFingerprint 是确定 JSON 字节的 SHA-256，只用于受控值比较，不是签名或运行态版本。
type ValueFingerprint struct {
	digest [32]byte
	report FingerprintReport
}

// Fingerprinter 固定编码预算，可并发处理独立不可变求值结果，使用后不可复制。
type Fingerprinter struct {
	options FingerprintOptions
	id      uint64
	faults  [len(configErrorKinds) + 3]nalog.EventGate
}

type fingerprintState struct {
	ctx     context.Context
	owner   *Fingerprinter
	hash    hash.Hash
	report  FingerprintReport
	sortErr error
	block   [4096]byte
}

var fingerprintConfigFault nalog.EventGate

// NewFingerprinter 业务作用：在候选编码前冻结输出和排序容量，避免摘要计算持有无界输出缓冲。
// 参数说明：
// - options：字节、节点、深度及排序工作预算，零值使用默认，负值或深度超过256拒绝。
// 返回：独立编码器；不读取来源，也不预先分配最大输出容量。
func NewFingerprinter(options FingerprintOptions) (result *Fingerprinter, err error) {
	defer func() {
		if err != nil {
			if decision := fingerprintConfigFault.Failure(); decision.Emit {
				configLogger.Error("configuration fingerprint options rejected", "operation", "fingerprint_config", "reason", "invalid", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if options.Bytes < 0 || options.Nodes < 0 || options.Depth < 0 || options.Depth > 256 || options.SortWork < 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	if options.Bytes == 0 {
		options.Bytes = 32 << 20
	}
	if options.Nodes == 0 {
		options.Nodes = 100000
	}
	if options.Depth == 0 {
		options.Depth = 64
	}
	if options.SortWork == 0 {
		options.SortWork = 8 << 20
	}
	result = &Fingerprinter{
		options: options,
		id:      configSequence.Add(1),
	}
	if decision := fingerprintConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration fingerprint options observed valid", "operation", "fingerprint_config", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration fingerprinter prepared", "operation", "fingerprint_prepare", "owner_id", result.id)
	return result, nil
}

// Sum 业务作用：对完整求值结果流式编码身份，输出超限时不交付可用于比较的部分摘要。
// 参数说明：
// - ctx：逐节点、排序和分块编码边界的取消与期限。
// - resolution：Resolver 交付的不可变完整结果，不接受 nil 或未初始化结果。
// 返回：全部编码成功后的身份和规模；不读取文件、不重新求值或发布配置。
func (f *Fingerprinter) Sum(ctx context.Context, resolution *Resolution) (result *ValueFingerprint, err error) {
	if f == nil || f.id == 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		f.observeFingerprint(result, err)
	}()
	if ctx == nil || resolution == nil || resolution.tree == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	state := fingerprintState{
		ctx:   ctx,
		owner: f,
		hash:  sha256.New(),
	}
	if err := state.value(resolution.tree, 0); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result = &ValueFingerprint{report: state.report}
	copy(result.digest[:], state.hash.Sum(nil))
	return result, nil
}

// write 业务作用：在复制字节前约束编码总量，并用有限块完成取消可观察的摘要输入。
// 参数说明：
// - text：已经确定的 JSON 字节片段，不保留到输出缓冲区。
// 返回：整段计费并输入 SHA-256，容量或取消失败后调用方必须丢弃本次摘要状态。
func (s *fingerprintState) write(text string) error {
	if !mergeCharge(&s.report.Bytes, len(text), s.owner.options.Bytes) {
		return &ConfigError{kind: Limit}
	}
	for len(text) > 0 {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		count := copy(s.block[:], text)
		_, _ = s.hash.Write(s.block[:count])
		text = text[count:]
	}
	return nil
}

// quote 业务作用：使用确定的 JSON 字符串编码，不让 HTML 或脚本环境转义改变配置值身份。
// 参数说明：
// - text：不可变求值结果中的合法 UTF-8 字符串或键。
// 返回：只转义 JSON 必需字符并保留其它 UTF-8 字节；预算和取消失败停止，不保留完整编码副本。
func (s *fingerprintState) quote(text string) error {
	// 原文加引号是最小成本，必须在扫描可能很长的文本前拒绝已经确定的超额。
	remaining := s.owner.options.Bytes - s.report.Bytes
	if remaining < 2 || len(text) > remaining-2 {
		return &ConfigError{kind: Limit}
	}
	if err := s.write("\""); err != nil {
		return err
	}
	start := 0
	for index := 0; index < len(text); index++ {
		if index%1024 == 0 {
			if err := s.ctx.Err(); err != nil {
				return err
			}
		}
		char := text[index]
		if char >= 0x20 && char != '"' && char != '\\' {
			continue
		}
		if err := s.write(text[start:index]); err != nil {
			return err
		}
		escaped := ""
		switch char {
		case '"':
			escaped = "\\\""
		case '\\':
			escaped = "\\\\"
		case '\b':
			escaped = "\\b"
		case '\t':
			escaped = "\\t"
		case '\n':
			escaped = "\\n"
		case '\f':
			escaped = "\\f"
		case '\r':
			escaped = "\\r"
		default:
			const digits = "0123456789abcdef"
			escaped = string([]byte{'\\', 'u', '0', '0', digits[char>>4], digits[char&15]})
		}
		if err := s.write(escaped); err != nil {
			return err
		}
		start = index + 1
	}
	if err := s.write(text[start:]); err != nil {
		return err
	}
	return s.write("\"")
}

// value 业务作用：在独立节点和深度门禁内递归编码私有树，保留数组顺序与标量类型。
// 参数说明：
// - value：已经归一化的当前节点，不执行用户自定义序列化方法。
// - depth：根为0的当前层级。
// 返回：完整节点编码成功；节点、深度、字节或排序工作超额均停止整轮。
func (s *fingerprintState) value(value any, depth int) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if depth > s.owner.options.Depth || !mergeCharge(&s.report.Nodes, 1, s.owner.options.Nodes) {
		return &ConfigError{kind: Limit}
	}
	switch value := value.(type) {
	case map[string]any:
		if len(value) > s.owner.options.Nodes-s.report.Nodes {
			return &ConfigError{kind: Limit}
		}
		keys := make([]string, 0, len(value))
		for key := range value {
			if err := s.ctx.Err(); err != nil {
				return err
			}
			keys = append(keys, key)
		}
		sort.Slice(keys, func(left, right int) bool {
			return s.less(keys[left], keys[right])
		})
		if s.sortErr != nil {
			return s.sortErr
		}
		if err := s.write("{"); err != nil {
			return err
		}
		for index, key := range keys {
			if index > 0 {
				if err := s.write(","); err != nil {
					return err
				}
			}
			if err := s.quote(key); err != nil {
				return err
			}
			if err := s.write(":"); err != nil {
				return err
			}
			if err := s.value(value[key], depth+1); err != nil {
				return err
			}
		}
		return s.write("}")
	case []any:
		if len(value) > s.owner.options.Nodes-s.report.Nodes {
			return &ConfigError{kind: Limit}
		}
		if err := s.write("["); err != nil {
			return err
		}
		for index, child := range value {
			if index > 0 {
				if err := s.write(","); err != nil {
					return err
				}
			}
			if err := s.value(child, depth+1); err != nil {
				return err
			}
		}
		return s.write("]")
	case string:
		return s.quote(value)
	case nil:
		return s.write("null")
	default:
		text, err := scalarText(value)
		if err != nil {
			return err
		}
		return s.write(text)
	}
}

// less 业务作用：以有限比较跨度确定对象键的 UTF-8 字节顺序，避免排序逃离工作和取消门禁。
// 参数说明：
// - left：左侧不可变键。
// - right：右侧不可变键。
// 返回：左键更小时为 true；首次失败保留错误，之后不再执行材料比较。
func (s *fingerprintState) less(left, right string) bool {
	if s.sortErr != nil {
		return false
	}
	if err := s.ctx.Err(); err != nil {
		s.sortErr = err
		return false
	}
	if !mergeCharge(&s.report.SortWork, min(len(left), len(right))+1, s.owner.options.SortWork) {
		s.sortErr = &ConfigError{kind: Limit}
		return false
	}
	return left < right
}

// observeFingerprint 业务作用：观察完整编码终态而不暴露值或可被字典枚举的摘要。
// 参数说明：
// - result：完整身份；nil 表示没有可交付结果。
// - err：正常返回的错误；未完成且无错误表示异常退出。
// 返回：固定有限拒绝、恢复和完成事件，日志返回前本次调用仍承担责任。
func (f *Fingerprinter) observeFingerprint(result *ValueFingerprint, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := f.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration fingerprint rejected", "operation", "fingerprint_reject", "owner_id", f.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range f.faults {
		if decision := f.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration fingerprint observed valid", "operation", "fingerprint_recovered", "owner_id", f.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration fingerprint completed", "operation", "fingerprint_complete", "owner_id", f.id, "bytes", result.report.Bytes, "nodes", result.report.Nodes)
}
