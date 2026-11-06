package nasecret

import (
	"log/slog"
	"strings"
)

// ErrorKind 是不包含材料、定位符或任意底层错误的稳定失败分类。
type ErrorKind string

const (
	// InvalidID 表示身份不符合有界ASCII分段规则，错误中不保留该身份。
	InvalidID ErrorKind = "invalid_id"
	// InvalidEncoding 表示未声明支持的解码方式，不回退为原始字节。
	InvalidEncoding ErrorKind = "invalid_encoding"
	// InvalidLimit 表示最终字节上限不在1至16MiB内。
	InvalidLimit ErrorKind = "invalid_limit"
	// TooManyFragments 表示分片超过32份，正文尚未复制。
	TooManyFragments ErrorKind = "too_many_fragments"
	// NoFragments 表示未提供任何分片；单份空分片由Empty裁决。
	NoFragments ErrorKind = "no_fragments"
	// InputTooLarge 表示编码输入超过最终上限反推的预算，正文尚未复制。
	InputTooLarge ErrorKind = "input_too_large"
	// DecodeFailed 表示完整拼接材料不符合所选编码，不返回部分输出。
	DecodeFailed ErrorKind = "decode_failed"
	// Empty 表示解码后的材料为空，不生成可用容器。
	Empty ErrorKind = "empty"
	// TooLarge 表示解码输出超过最终上限，即使编码输入仍在舍入后的预算内。
	TooLarge ErrorKind = "too_large"
	// Destroyed 表示nil、零值或已销毁容器不能再产生副本。
	Destroyed ErrorKind = "destroyed"
	// InvalidContext 表示缺少显式context，调用不开始复制材料。
	InvalidContext ErrorKind = "invalid_context"
	// InvalidGeneration 表示代号为零，不能形成有效材料快照。
	InvalidGeneration ErrorKind = "invalid_generation"
	// DuplicateID 表示同一快照声明了重复身份，不以最后一项覆盖先前材料。
	DuplicateID ErrorKind = "duplicate_id"
	// SnapshotLimit 表示快照条目数或累计正文超过明确额度，拒绝交付部分集合。
	SnapshotLimit ErrorKind = "snapshot_limit"
	// InvalidReader 表示来源接口或其中的引用为nil，整批读取尚未开始。
	InvalidReader ErrorKind = "invalid_reader"
	// ReadLimit 表示所有分片共用的实际Read调用额度耗尽，尚未证明整批EOF。
	ReadLimit ErrorKind = "read_limit"
	// Unreadable 表示来源读取失败、返回非法长度或连续100次无进展，不保留底层错误正文。
	Unreadable ErrorKind = "unreadable"
	// InvalidReference 表示根能力、来源选择或定位元数据不符合显式引用合同。
	InvalidReference ErrorKind = "invalid_reference"
	// ReferenceLimit 表示文件定位文本超过单项或累计元数据额度。
	ReferenceLimit ErrorKind = "reference_limit"
	// Unsupported 表示当前平台没有提供受控非阻塞普通文件打开合同。
	Unsupported ErrorKind = "unsupported"
	// FileReadFailed 表示文件无法打开或取得元数据，不保留定位符和系统错误正文。
	FileReadFailed ErrorKind = "file_read_failed"
	// FileType 表示实际打开的句柄不是普通文件，不能作为材料来源。
	FileType ErrorKind = "file_type"
	// SourceChanged 表示读取期间观察到身份、模式、长度或修改时刻变化，不交付该次材料。
	SourceChanged ErrorKind = "source_changed"
	// CloseFailed 表示本次打开的文件未能成功关闭，材料不会交付。
	CloseFailed ErrorKind = "close_failed"
	// InvalidProvider 表示注册名称、adapter或绑定句柄无效，不执行外部读取。
	InvalidProvider ErrorKind = "invalid_provider"
	// MissingProvider 表示固定注册表没有该来源，不使用其它adapter回退。
	MissingProvider ErrorKind = "missing_provider"
	// ProviderLimit 表示固定注册表超过16份adapter，整批拒绝。
	ProviderLimit ErrorKind = "provider_limit"
	// ProviderFailed 表示adapter返回失败，不保留可能含响应正文或凭据的原始错误。
	ProviderFailed ErrorKind = "provider_failed"
)

// SecretError 仅保留经过校验的ID与固定分类，默认格式化和日志不展开ID。
type SecretError struct {
	id   string
	kind ErrorKind
}

// validSecretID 业务作用：把材料身份限定为有界ASCII命名层级，不授予文件路径或外部来源权限。
// 参数说明：
// - id：宿主材料身份，不做trim、大小写或Unicode规范化。
// 返回：总长1至128字节且每个非空段只含字母数字-_.并非单独.或..时成立。
func validSecretID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for _, segment := range strings.Split(id, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
		for _, value := range []byte(segment) {
			if value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '-' || value == '_' || value == '.' {
				continue
			}
			return false
		}
	}
	return true
}

// secretError 业务作用：构造固定分类并阻止非法身份进入可保留错误对象。
// 参数说明：
// - id：候选关联身份，非法值统一丢弃。
// - kind：组件内部给出的固定失败类别。
// 返回：不持有输入分片、材料或底层解码错误的错误对象。
func secretError(id string, kind ErrorKind) *SecretError {
	if !validSecretID(id) {
		id = ""
	}
	return &SecretError{
		id:   id,
		kind: kind,
	}
}

// Kind 业务作用：向调用方交付可判定失败分类，避免从错误正文提取控制含义。
// 参数说明: 无。
// 返回：固定分类，nil接收者为空。
func (e *SecretError) Kind() ErrorKind {
	if e == nil {
		return ""
	}
	return e.kind
}

// ID 业务作用：向显式请求关联身份的调用方提供校验后的材料ID。
// 参数说明: 无。
// 返回：原样的有效ID；非法ID、无关联材料或nil接收者为空，不返回材料内容。
func (e *SecretError) ID() string {
	if e == nil {
		return ""
	}
	return e.id
}

// Error 业务作用：提供默认可记录的固定失败文本，不展开材料ID或正文。
// 参数说明: 无。
// 返回：组件名称和固定分类，错误值的复制格式化也不展开身份。
func (e SecretError) Error() string {
	return "nasecret: " + string(e.kind)
}

// GoString 业务作用：保持详细格式化中的材料和身份保护。
// 参数说明: 无。
// 返回：与Error相同的固定分类文本。
func (e SecretError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：避免结构化日志递归展开错误内部身份。
// 参数说明: 无。
// 返回：固定失败分类文本。
func (e SecretError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}
