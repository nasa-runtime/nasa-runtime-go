package nadisc_consul

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
)

var (
	ErrCheckMissing  = errors.New("nadisc-consul: owned registration check absent")
	ErrCheckConflict = errors.New("nadisc-consul: registration check identity or definition changed")
	ErrCheckMode     = errors.New("nadisc-consul: operation not supported for this check mode")
)

// HTTPHealthCheck 由固定 Consul agent 请求宿主配置的独立 HTTP 或 HTTPS 健康端点。
type HTTPHealthCheck struct {
	URL       string
	Interval  time.Duration
	Timeout   time.Duration
	UserAgent string // 零值使用 nasa-runtime-go。
}

// CheckStatus 是原 agent 上自有检查的健康状态，供调用方进一步核对目录证据。
type CheckStatus string

const (
	CheckPassing  CheckStatus = "passing"
	CheckWarning  CheckStatus = "warning"
	CheckCritical CheckStatus = "critical"
)

type agentRegistrationCheck struct {
	CheckID          string
	Name             string
	Status           string
	TTL              string      `json:",omitempty"`
	HTTP             string      `json:",omitempty"`
	Interval         string      `json:",omitempty"`
	Timeout          string      `json:",omitempty"`
	Header           http.Header `json:",omitempty"`
	DisableRedirects bool        `json:",omitempty"`
	TLSSkipVerify    bool
}

type agentCheck struct {
	CheckID     string
	ServiceID   string
	ServiceName string
	Type        string
	Interval    string
	Timeout     string
	Status      json.RawMessage
}

// registrationCheck 业务作用：冻结唯一健康模式和明确有界的检查定义，使实例先以 critical 写入。
// 参数说明：
// - id：与唯一 Service ID 绑定的检查标识。
// - ttl：应用报告的有效期，未给出其它模式时默认三十秒。
// - configured：可选 HTTP 检查，由 agent 调度。
// 返回：Consul 请求体及冻结后的 HTTP 定义。模式冲突或期限无法准确表达时拒绝。
func registrationCheck(id string, ttl time.Duration, configured *HTTPHealthCheck) (agentRegistrationCheck, HTTPHealthCheck, error) {
	check := agentRegistrationCheck{
		CheckID: id,
		Name:    "application eligibility",
		Status:  string(CheckCritical),
	}
	if configured == nil {
		if ttl == 0 {
			ttl = 30 * time.Second
		}
		if ttl < time.Second || ttl > 24*time.Hour || ttl%time.Millisecond != 0 {
			return agentRegistrationCheck{}, HTTPHealthCheck{}, nadisc.ErrConfig
		}
		check.TTL = strconv.FormatInt(ttl.Milliseconds(), 10) + "ms"
		return check, HTTPHealthCheck{}, nil
	}
	frozen := *configured
	if ttl != 0 || frozen.Interval < time.Second || frozen.Interval > 24*time.Hour ||
		frozen.Interval%time.Millisecond != 0 || frozen.Timeout <= 0 || frozen.Timeout >= frozen.Interval ||
		frozen.Timeout%time.Millisecond != 0 {
		return agentRegistrationCheck{}, HTTPHealthCheck{}, nadisc.ErrConfig
	}
	if _, err := consulEndpoint(frozen.URL); err != nil {
		return agentRegistrationCheck{}, HTTPHealthCheck{}, err
	}
	if frozen.UserAgent == "" {
		frozen.UserAgent = httpclient.DefaultUserAgent
	}
	if len(frozen.UserAgent) > 1024 || !utf8.ValidString(frozen.UserAgent) ||
		strings.TrimSpace(frozen.UserAgent) == "" || strings.ContainsFunc(frozen.UserAgent, unicode.IsControl) {
		return agentRegistrationCheck{}, HTTPHealthCheck{}, nadisc.ErrConfig
	}
	// 定时网络探针保持显式目的地和系统证书验证，重定向不能扩大访问范围。
	check.HTTP = frozen.URL
	check.Interval = strconv.FormatInt(frozen.Interval.Milliseconds(), 10) + "ms"
	check.Timeout = strconv.FormatInt(frozen.Timeout.Milliseconds(), 10) + "ms"
	check.DisableRedirects = true
	check.Header = http.Header{
		"User-Agent": {frozen.UserAgent},
	}
	return check, frozen, nil
}

// ReportTTL 业务作用：以本地业务资格更新固定 agent 上的自有 TTL 检查，保留维护状态和其它检查。
// 参数说明：
// - ctx：获取本地许可、验证原身份和提交的单次总期限。
// - ready：传入已由宿主确认的本地资格，true 报告 passing，false 报告 critical。
// 返回：原检查明确接受状态后成功。首次发布的宿主门禁也保护 passing；原服务或检查缺席时不重建。
func (r *Registration) ReportTTL(ctx context.Context, ready bool) error {
	if r == nil || r.state == nil || ctx == nil {
		return nadisc.ErrConfig
	}
	s := r.state
	if s.http.URL != "" {
		return ErrCheckMode
	}
	budget, cancel := context.WithTimeout(ctx, s.agent.options.Timeout)
	defer cancel()
	if err := s.acquire(budget); err != nil {
		return err
	}
	defer func() {
		<-s.gate
	}()
	// 完整的服务和检查归属同时成立才允许延长 TTL，缺席或检查被接管均不创建替代记录。
	if _, err := s.verifyCheck(budget); err != nil {
		return err
	}
	action := "fail"
	var admit httpclient.ExternalAdmission
	if ready {
		action = "pass"
		admit = s.admit
	}
	// 上报 critical 解除原健康资格，即使宿主停止授权新的 passing 也必须能提交。
	_, err := s.agent.request(budget, http.MethodPut, "/v1/agent/check/"+action+"/"+s.checkID, nil, nil, admit)
	if errors.Is(err, ErrRegistrationMissing) {
		return ErrCheckMissing
	}
	return err
}

// CheckStatus 业务作用：读取原 agent 的自有检查定义与健康状态，为后续目录健康确认提供前置依据。
// 参数说明：
// - ctx：完整身份和健康回查的单次期限。
// 返回：当前明确状态。身份、模式或时限不匹配、缺席、未知状态分别报告错误。
func (r *Registration) CheckStatus(ctx context.Context) (CheckStatus, error) {
	if r == nil || r.state == nil || ctx == nil {
		return "", nadisc.ErrConfig
	}
	s := r.state
	budget, cancel := context.WithTimeout(ctx, s.agent.options.Timeout)
	defer cancel()
	if err := s.acquire(budget); err != nil {
		return "", err
	}
	defer func() {
		<-s.gate
	}()
	check, err := s.verifyCheck(budget)
	if err != nil {
		return "", err
	}
	return check.health()
}

// health 业务作用：把真实 agent 检查值限制在明确的健康事实域，供就绪裁决使用。
// 参数说明: 无。
// 返回：明确 passing、warning 或 critical。缺少、格式错或未知的状态拒绝建立证据。
func (check agentCheck) health() (CheckStatus, error) {
	var status CheckStatus
	if json.Unmarshal(check.Status, &status) != nil {
		return "", nadisc.ErrEvidence
	}
	switch status {
	case CheckPassing, CheckWarning, CheckCritical:
		return status, nil
	default:
		return "", nadisc.ErrEvidence
	}
}

// verifyCheck 业务作用：在原服务仍由本注册所有时复验自有检查身份和可读取的冻结定义。
// 参数说明：
// - ctx：同一已取得本地许可的读取或更新预算。
// 返回：已验证的原检查。服务或检查确定缺席、归属冲突与证据不完整分别保留。
func (s *registrationState) verifyCheck(ctx context.Context) (agentCheck, error) {
	exists, err := s.verifyOwned(ctx)
	if err != nil {
		return agentCheck{}, err
	}
	if !exists {
		return agentCheck{}, ErrRegistrationMissing
	}
	body, err := s.agent.request(ctx, http.MethodGet, "/v1/agent/checks", url.Values{
		"filter": {"CheckID == " + strconv.Quote(s.checkID)},
	}, nil, nil)
	if errors.Is(err, ErrRegistrationMissing) {
		// 检查列表接口不可用时，不能从 HTTP 状态推断原服务或检查缺席。
		return agentCheck{}, nadisc.ErrUnavailable
	}
	if err != nil {
		return agentCheck{}, err
	}
	var checks map[string]agentCheck
	if json.Unmarshal(body, &checks) != nil || checks == nil {
		return agentCheck{}, nadisc.ErrEvidence
	}
	if len(checks) == 0 {
		return agentCheck{}, ErrCheckMissing
	}
	check, exists := checks[s.checkID]
	expected := s.checkType()
	// 仍可见的 Service ID 不能证明原 Check ID 属于本服务或仍使用声明的检查模式。
	if !exists || len(checks) != 1 || check.CheckID != s.checkID || check.ServiceID != s.id || check.ServiceName != s.service || check.Type != expected {
		return agentCheck{}, ErrCheckConflict
	}
	if expected == "http" {
		interval, intervalErr := time.ParseDuration(check.Interval)
		timeout, timeoutErr := time.ParseDuration(check.Timeout)
		// 延长既有检查的周期或超时会让旧 passing 超出配置的有效窗口。
		if intervalErr != nil || timeoutErr != nil || interval != s.http.Interval || timeout != s.http.Timeout {
			return agentCheck{}, ErrCheckConflict
		}
	}
	return check, nil
}

// checkType 业务作用：让 agent 和目录验证采用同一冻结健康协议。
// 参数说明: 无。
// 返回：本注册声明的 Consul 检查类型。
func (s *registrationState) checkType() string {
	if s.http.URL != "" {
		return "http"
	}
	return "ttl"
}
