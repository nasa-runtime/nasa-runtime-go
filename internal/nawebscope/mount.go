package nawebscope

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// ValidMountPath 核对应用 HTTP 监听及授权目录共用的挂载前缀。
//
// 业务作用：前缀必须是固定绝对路径，避免动态模板或歧义分段改写策略作用范围。
// 参数说明:
//   - prefix：可空的统一静态路径。
//
// 返回：空前缀或合法的静态非根路径为 true，其它声明拒绝。
func ValidMountPath(prefix string) bool {
	return prefix == "" || len(prefix) <= 4096 && utf8.ValidString(prefix) && prefix[0] == '/' &&
		!strings.HasSuffix(prefix, "/") && !strings.Contains(prefix, "//") &&
		!strings.ContainsAny(prefix, "{}*?#") && !strings.ContainsFunc(prefix, unicode.IsSpace) &&
		!strings.ContainsFunc(prefix, unicode.IsControl)
}

// MountedPath 将已验证的原业务路径转为真实线上匹配模板。
//
// 业务作用：根路由只由无尾斜线的挂载点接纳，授权目录和公开文档均须使用同一实际地址。
// 参数说明:
//   - prefix：本应用已校验的固定挂载前缀。
//   - relative：原路由树中的绝对模板。
//
// 返回：实际挂载路径；前缀为空时沿用原模板。
func MountedPath(prefix, relative string) string {
	if prefix != "" && relative == "/" {
		return prefix
	}
	return prefix + relative
}
