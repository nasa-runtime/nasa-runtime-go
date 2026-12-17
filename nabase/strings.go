package nabase

import "strings"

// IsBlank 业务作用：识别配置或业务文本中缺少非空白内容的值。
// 参数说明：
// - value：待判断的原始文本。
// 返回：空字符串或全部为 Unicode 空白时为 true。
func IsBlank(value string) bool {
	return strings.TrimSpace(value) == ""
}

// NonBlank 业务作用：清洗可选文本的存在性，同时保留正文的原始格式。
// 参数说明：
// - value：待采用的文本，缺省可用空字符串表达。
// 返回：含非空白内容时原样返回，空或纯空白时返回空值和 false。
func NonBlank(value string) (string, bool) {
	if IsBlank(value) {
		return "", false
	}
	return value, true
}

// NonEmpty 业务作用：判断配置值是否有字节内容，供空白本身具有业务意义的场景使用。
// 参数说明：
// - value：待采用的文本。
// 返回：存在字节时原样返回，包括纯空白。零长度时返回空值和 false。
func NonEmpty(value string) (string, bool) {
	return value, value != ""
}

// TrimmedNonBlank 业务作用：裁剪配置或请求参数的外层空白并判定其是否可用。
// 参数说明：
// - value：待清洗的原始文本。
// 返回：裁剪后的非空值，或者空值和 false。
func TrimmedNonBlank(value string) (string, bool) {
	return NonEmpty(strings.TrimSpace(value))
}

// IsNotBlank 业务作用：判断输入能否作为要求存在正文的值。
// 参数说明：
// - value：原始文本。
// 返回：至少含一个非 Unicode 空白字符时为真。
func IsNotBlank(value string) bool {
	return !IsBlank(value)
}

// TrimToString 业务作用：去掉配置或业务文本两端的 Unicode 空白，同时保留空值。
// 参数说明：
// - value：原始文本。
// 返回：裁剪后的文本，内部空白保留。
func TrimToString(value string) string {
	return strings.TrimSpace(value)
}

// OptionNonBlank 业务作用：接收可空字段，保留存在正文时的原始格式。
// 参数说明：
// - value：可缺省的原始文本。
// 返回：非空白时返回原值和 true，否则返回空值和 false。
func OptionNonBlank(value *string) (string, bool) {
	if value == nil {
		return "", false
	}
	return NonBlank(*value)
}

// OptionTrimmed 业务作用：从可空字段取得外层空白已移除的有效正文。
// 参数说明：
// - value：可缺省的原始文本。
// 返回：有正文时返回裁剪值和 true，缺省或纯空白时返回空值和 false。
func OptionTrimmed(value *string) (string, bool) {
	if value == nil {
		return "", false
	}
	return TrimmedNonBlank(*value)
}
