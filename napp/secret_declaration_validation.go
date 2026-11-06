package napp

import (
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nasecret"
)

// validApplicationSecretID 业务作用：限制应用材料身份为有界ASCII层级，不将其解释为外部访问权限。
// 参数说明：
// - id：secrets映射中的身份原文，不做trim或大小写归一化。
// 返回：1至128字节、非空且非特殊路径段、每段仅含字母数字-_.时成立。
func validApplicationSecretID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for _, segment := range strings.Split(id, "/") {
		if segment == "" || segment == "." || segment == ".." || !secretASCIIName(segment) {
			return false
		}
	}
	return true
}

// secretASCIIName 业务作用：识别不带分隔符的ASCII身份段，避免隐式Unicode或路径规范化。
// 参数说明：
// - name：已经由调用方检查长度的身份段。
// 返回：所有字节仅为字母数字、连字符、下划线或点时成立。
func secretASCIIName(name string) bool {
	for _, value := range []byte(name) {
		if value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '-' || value == '_' || value == '.' {
			continue
		}
		return false
	}
	return true
}

// secretDeclaredBytes 业务作用：只接受明确的正整数字节上限，拒绝浮点、文本和超过材料硬边界的值。
// 参数说明：
// - value：Resolution归一化后的max_bytes值，只接受int64或uint64。
// 返回：1至16MiB范围内的上限，非法类型或范围返回零。
func secretDeclaredBytes(value any) int {
	switch number := value.(type) {
	case int64:
		if number > 0 && number <= nasecret.MaxBytes {
			return int(number)
		}
	case uint64:
		if number > 0 && number <= nasecret.MaxBytes {
			return int(number)
		}
	}
	return 0
}

// secretReferenceText 业务作用：对尚未授予读取权限的来源元数据实施固定文本边界。
// 参数说明：
// - text：引用原文，不做trim或解码。
// - maximum：该来源允许的最大UTF-8字节数。
// 返回：非空、有效UTF-8、不超额且没有Unicode控制字符时成立。
func secretReferenceText(text string, maximum int) bool {
	return len(text) > 0 && len(text) <= maximum && utf8.ValidString(text) && strings.IndexFunc(text, unicode.IsControl) < 0
}

// validSecretConfigPath 业务作用：把材料引用限制为严格点分对象路径，避免数组解释或声明自引用改变投影语义。
// 参数说明：
// - path：最多512字节的配置引用，不能以secrets为首段。
// 返回：最多128个非空对象键段、没有ASCII空白或数组括号时成立；不读取对应节点。
func validSecretConfigPath(path string) bool {
	if !secretReferenceText(path, 512) || strings.ContainsAny(path, "[] ") {
		return false
	}
	segments := strings.Split(path, ".")
	if len(segments) > 128 || segments[0] == "secrets" {
		return false
	}
	for _, segment := range segments {
		if segment == "" {
			return false
		}
	}
	return true
}

// validSecretEnvironmentName 业务作用：把材料环境引用限定为确切ASCII名称，不使用规范化或隐式前缀匹配。
// 参数说明：
// - name：材料声明或宿主环境授权中的原样名称。
// 返回：1至255字节且只含ASCII字母数字和下划线时成立，不查询进程环境。
func validSecretEnvironmentName(name string) bool {
	return secretReferenceText(name, 255) && !strings.ContainsAny(name, "-.") && secretASCIIName(name)
}

// validSecretFilePath 业务作用：对宿主授权和候选声明统一执行规范相对路径约束，避免隐式清洗改变文件身份。
// 参数说明：
// - path：相对于宿主固定根的路径原文，最多4096个UTF-8字节。
// 返回：非空、本地、非根路径、无控制字符且Clean不改写时成立；不访问文件系统或判断文件存在。
func validSecretFilePath(path string) bool {
	return secretReferenceText(path, nasecret.MaxFilePathBytes) && path != "." && filepath.IsLocal(path) && filepath.Clean(path) == path
}

// parseSecretFragment 业务作用：识别唯一外部标签和严格来源元数据，不根据候选内容取得任何来源能力。
// 参数说明：
// - value：分片节点，只能包含config_path、env、file、provider之一。
// 返回：有序引用的单个私有值；未知字段、无效身份、绝对或非规范文件路径均拒绝。
func parseSecretFragment(value any) (secretFragment, error) {
	var fragment secretFragment
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) != 1 {
		return fragment, ErrSecretDeclarationsInvalid
	}
	for kind, value := range mapping {
		fragment.kind = kind
		if kind == "provider" {
			provider, ok := value.(map[string]any)
			if !ok || len(provider) != 2 {
				return fragment, ErrSecretDeclarationsInvalid
			}
			fragment.reference, _ = provider["provider"].(string)
			fragment.key, _ = provider["key"].(string)
			if !secretReferenceText(fragment.reference, 64) || !secretASCIIName(fragment.reference) || !secretReferenceText(fragment.key, 512) {
				return fragment, ErrSecretDeclarationsInvalid
			}
			return fragment, nil
		}
		fragment.reference, ok = value.(string)
		if !ok {
			return fragment, ErrSecretDeclarationsInvalid
		}
		switch kind {
		case "config_path":
			if !validSecretConfigPath(fragment.reference) {
				return fragment, ErrSecretDeclarationsInvalid
			}
		case "env":
			if !validSecretEnvironmentName(fragment.reference) {
				return fragment, ErrSecretDeclarationsInvalid
			}
		case "file":
			if !validSecretFilePath(fragment.reference) {
				return fragment, ErrSecretDeclarationsInvalid
			}
		default:
			return fragment, ErrSecretDeclarationsInvalid
		}
	}
	return fragment, nil
}
