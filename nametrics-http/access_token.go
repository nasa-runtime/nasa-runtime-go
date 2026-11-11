package nametrics_http

import (
	"crypto/sha256"
	"crypto/subtle"
	"log/slog"
	"net/http"
	"strings"
)

const MaxAccessTokenBytes = 4096

type AccessToken struct {
	state *accessTokenState
}

type accessTokenState struct {
	digest [sha256.Size]byte
	length int
}

// NewAccessToken 业务作用：为启动期注入的固定Bearer凭据建立不可回读的校验材料，防止默认诊断展开原文。
// 参数说明：
// - value：1至4096字节ASCII可见非空白凭据，不裁剪或规范化，由宿主管理来源与生命周期。
// 返回：只持有SHA256校验值和长度的资格；无效返回ErrInvalid，不保留可回读原文或输出日志。
func NewAccessToken(value string) (*AccessToken, error) {
	if len(value) < 1 || len(value) > MaxAccessTokenBytes {
		return nil, ErrInvalid
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 0x21 || value[i] > 0x7e {
			return nil, ErrInvalid
		}
	}
	material := []byte(value)
	digest := sha256.Sum256(material)
	clear(material)
	return &AccessToken{state: &accessTokenState{
		digest: digest,
		length: len(value),
	}}, nil
}

// authorize 业务作用：在申请采集额度前核验唯一Authorization，避免匿名或歧义凭据触发读者。
// 参数说明：
// - token：处理器构造时冻结的原校验材料。
// - headers：原HTTP头，仅接受一个大小写无关的Authorization键且只有一个值。
// 返回：严格Bearer前缀、未裁剪正文、长度和固定大小摘要均匹配时true；超长或歧义直接拒绝，不记录请求材料。
func authorize(token *accessTokenState, headers http.Header) bool {
	value, found := "", false
	for name, values := range headers {
		if !strings.EqualFold(name, "Authorization") {
			continue
		}
		if found || len(values) != 1 {
			return false
		}
		found = true
		value = values[0]
	}
	if !found || !strings.HasPrefix(value, "Bearer ") {
		return false
	}
	supplied := value[len("Bearer "):]
	if len(supplied) < 1 || len(supplied) > MaxAccessTokenBytes {
		return false
	}
	material := []byte(supplied)
	digest := sha256.Sum256(material)
	clear(material)
	equalDigest := subtle.ConstantTimeCompare(digest[:], token.digest[:])
	equalLength := subtle.ConstantTimeEq(int32(len(supplied)), int32(token.length))
	return equalDigest&equalLength == 1
}

// String 业务作用：凭据默认格式化不展开校验材料、长度或原文。
// 参数说明: 无。
// 返回：固定类型摘要。
func (t AccessToken) String() string {
	return "nametrics_http.AccessToken"
}

// GoString 业务作用：详细格式化同样保持凭据材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (t AccessToken) GoString() string {
	return t.String()
}

// LogValue 业务作用：结构化日志只交付固定类型摘要，避免反射输出校验材料。
// 参数说明: 无。
// 返回：不含原文、摘要或长度的字符串值。
func (t AccessToken) LogValue() slog.Value {
	return slog.StringValue(t.String())
}
