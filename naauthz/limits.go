package naauthz

import (
	"errors"
	"strings"
	"unicode/utf8"
)

const (
	MaxRoutes             = 1024
	MaxRouteIDBytes       = 1024
	MaxScopeBytes         = 256
	MaxScopesPerPolicy    = 256
	MaxPolicyScopeEntries = 16384
	MaxPolicyTextBytes    = 1 << 20
	MaxPrincipalScopes    = 1024
	MaxPrincipalTextBytes = 64 << 10
	MaxIdentityBytes      = 1024
	MaxExemptionTextBytes = MaxRoutes * MaxRouteIDBytes
)

var (
	ErrPrincipalInvalid = errors.New("naauthz: invalid principal declaration")
	ErrPolicyInvalid    = errors.New("naauthz: invalid route policy declaration")
	ErrSnapshotInvalid  = errors.New("naauthz: invalid decision snapshot declaration")
	ErrCapacity         = errors.New("naauthz: declaration capacity exceeded")
)

// authzText 业务作用：在复制声明前确认有界UTF8文本，保持路由、scope及认证身份的原始精确值。
// 参数说明：
// - value：不做大小写或Unicode归一的声明材料。
// - maximum：当前字段允许的最大UTF8字节数。
// - required：是否拒绝空串或全空白值，合法非空文本仍不trim。
// 返回：完整文本满足边界时true，不调用宿主转换或输出原文。
func authzText(value string, maximum int, required bool) bool {
	return len(value) <= maximum && utf8.ValidString(value) && (!required || strings.TrimSpace(value) != "")
}
