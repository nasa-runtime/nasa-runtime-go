package nanacos

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"nasa/nabase/httpclient"
)

const namingLoginPath = "/v3/auth/user/login"

// NamingLogin 冻结用于 Nacos 原生 HTTP 登录的用户名和密码。
type NamingLogin struct {
	username string
	password string
}

type namingLoginCache struct {
	credentials NamingLogin
	turn        chan struct{}
	cached      atomic.Pointer[namingLoginToken]
}

type namingLoginToken struct {
	value      string
	validUntil time.Time
}

// NewNamingLogin 业务作用：固定同一命名权威的登录材料并保持其诊断不可见。
// 参数说明：
// - username：部署中授权访问当前 Nacos 作用域的账号。
// - password：同一账号的实际密码。
// 返回：可交给客户端的不可变登录材料。空值或非法 UTF-8 拒绝。
func NewNamingLogin(username, password string) (*NamingLogin, error) {
	if username == "" || password == "" || !utf8.ValidString(username) || !utf8.ValidString(password) {
		return nil, ErrConfig
	}
	return &NamingLogin{
		username: username,
		password: password,
	}, nil
}

// String 业务作用：普通格式化只能观察登录材料类型。
// 参数说明: 无。
// 返回：稳定摘要，不展开账号和密码。
func (login NamingLogin) String() string {
	return "nanacos.NamingLogin"
}

// GoString 业务作用：详细格式化沿用同一材料隐藏边界。
// 参数说明: 无。
// 返回：固定摘要，不使用结构体反射显示原值。
func (login NamingLogin) GoString() string {
	return login.String()
}

// current 业务作用：用本地单次登录权共享原凭据，未收到完整应答时不产生可用的缓存代次。
// 参数说明：
// - ctx：业务操作同时用于排队、鉴权和后续传输的原期限。
// - client：同一命名权威和实际 HTTP 借用来源。
// 返回：仍有效的原令牌代次。过期或已撤销时仅有一个有界登录请求，失败不重新播放。
func (login *namingLoginCache) current(ctx context.Context, client *Client) (*namingLoginToken, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(ErrTokenUnavailable, err)
	}
	if token := login.cached.Load(); token != nil && time.Now().Before(token.validUntil) {
		return token, nil
	}
	// 缓存缺失或过期时只授予一个登录者访问远端，其它调用继续遵守自己的期限。
	select {
	case login.turn <- struct{}{}:
	case <-ctx.Done():
		return nil, errors.Join(ErrTokenUnavailable, ctx.Err())
	}
	defer func() {
		<-login.turn
	}()
	if token := login.cached.Load(); token != nil && time.Now().Before(token.validUntil) {
		return token, nil
	}
	response, err := httpclient.PostForm(ctx, client.http, httpclient.RequestConfig{
		URL:              client.requestURL(namingLoginPath),
		External:         true,
		Headers:          nacosHeaders(client.userAgent),
		MaxResponseBytes: client.responseLimit,
	}, url.Values{
		"username": {login.credentials.username},
		"password": {login.credentials.password},
	}, httpclient.CallOptions{})
	if err != nil {
		if response != nil && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
			return nil, errors.Join(ErrTokenUnavailable, ErrAuthentication)
		}
		if errors.Is(err, httpclient.ErrResponseLimit) {
			return nil, errors.Join(ErrTokenUnavailable, httpclient.ErrResponseLimit)
		}
		return nil, errors.Join(ErrTokenUnavailable, ErrRequest, ctx.Err())
	}
	var reply struct {
		Value string `json:"accessToken"`
		TTL   uint64 `json:"tokenTtl"`
	}
	if response == nil || json.Unmarshal(response.Body, &reply) != nil || !validNacosAccessToken(reply.Value) ||
		reply.TTL < 2 || reply.TTL > 31_536_000 {
		// 缺少可验证的过期信息时不能根据本地默认时钟猜测授权寿命。
		return nil, errors.Join(ErrTokenUnavailable, ErrResponse)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(ErrTokenUnavailable, err)
	}
	token := &namingLoginToken{
		value:      reply.Value,
		validUntil: time.Now().Add(time.Duration(reply.TTL*4/5) * time.Second),
	}
	login.cached.Store(token)
	return token, nil
}

// validNacosAccessToken 业务作用：限制用于授权头的原令牌语法，避免凭据截断或头字段注入。
// 参数说明：
// - token：当前拥有的访问令牌字符串。
// 返回：可交付原 HTTP 头边界时为 true。
func validNacosAccessToken(token string) bool {
	return len(token) > 0 && len(token) <= 8192 && !strings.ContainsAny(token, " \t\r\n")
}

// namingAuthorization 业务作用：为当前原请求取得同一登录权威的令牌和用于撤权的原缓存代次。
// 参数说明：
// - ctx：实际业务和登录共享的原期限。
// 返回：令牌、当前受管凭据代次和鉴权错误。外部令牌来源由其宿主自行管理失效。
func (c *Client) namingAuthorization(ctx context.Context) (string, *namingLoginToken, error) {
	if c.login == nil {
		token, err := nacosAccessToken(ctx, c.accessToken)
		return token, nil, err
	}
	credential, err := c.login.current(ctx, c)
	if err != nil {
		return "", nil, err
	}
	return credential.value, credential, nil
}

// revokeNamingCredential 业务作用：收到真实 Nacos 鉴权拒绝时撤销该请求所用的原缓存代次。
// 参数说明：
// - credential：原请求借用的令牌代次，nil 表示不由当前客户端管理。
// 返回：只撤销与当前缓存仍相同的代次，旧拒绝不影响已换新的凭据。
func (c *Client) revokeNamingCredential(credential *namingLoginToken) {
	if credential != nil {
		// 原请求可能比新登录更晚结束，只能撤销曾交给它使用的实际代次。
		c.login.cached.CompareAndSwap(credential, nil)
	}
}
