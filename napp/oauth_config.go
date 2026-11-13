package napp

import (
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"strings"
	"time"

	"nasa/nalog"
	"nasa/naml"
	oauth "nasa/nauth-oauth"
)

var ErrOAuthConfigInvalid = errors.New("napp: invalid OAuth configuration plan")
var ErrOAuthConfigCapacity = errors.New("napp: OAuth configuration capacity exceeded")
var oauthConfigFaults [6]nalog.EventGate

type OAuthSource string

const (
	OAuthStaticSource   OAuthSource = "jwks"
	OAuthJWKSURLSource  OAuthSource = "jwks_uri"
	OAuthMetadataSource OAuthSource = "metadata_uri"
)

// OAuthPlan 只固定同一配置快照的认证声明，不代表已取钥、开放业务或安装路由。
type OAuthPlan struct {
	state *oauthPlanState
}

type oauthPlanState struct {
	fields OAuthPlanFields
}

type OAuthPlanFields struct {
	SnapshotVersion uint64
	Source          OAuthSource
	Options         OAuthOptions
}

type OAuthPlanBindings struct {
	Name         string
	Dependencies []string
	Readiness    ReadinessContributor
	RootCAs      *x509.CertPool
}

// ParseOAuthPlan 业务作用：从原完整求值结果冻结auth三种来源与访问策略，副作用前拒绝不完整或歧义声明。
// 参数说明：
// - ctx：读取、完整验证、诊断与交付的原预算，不读取环境或秘密来源。
// - source：已经完成来源授权及求值的原Resolution，只读取auth。
// 返回：完整私有计划；缺失、null、未知字段、类型、预算或取消失败无部分交付，不取钥或创建组件。
func ParseOAuthPlan(ctx context.Context, source *naml.Resolution) (*OAuthPlan, error) {
	if source == nil || source.Report().Nodes == 0 {
		observeOAuthConfig(ctx, 0, false, ErrOAuthConfigInvalid)
		return nil, ErrOAuthConfigInvalid
	}
	// 原不可变结果先于context与日志回调捕获，公开句柄重赋不能改变本次来源。
	frozen := *source
	return parseOAuthPlan(ctx, &frozen, 0)
}

// OAuthPlan 业务作用：把auth声明绑定原快照版本，避免多个字段从不同期望配置拼成混合信任策略。
// 参数说明：
// - ctx：同次读取、验证及交付预算。
// 返回：原版本的完整认证计划；零值快照拒绝，不安装认证器或读取后续快照。
func (s *ConfigSnapshot) OAuthPlan(ctx context.Context) (*OAuthPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		observeOAuthConfig(ctx, 0, false, ErrConfigSnapshotInvalid)
		return nil, ErrConfigSnapshotInvalid
	}
	frozen, version := *s.resolution, s.version
	return parseOAuthPlan(ctx, &frozen, version)
}

// parseOAuthPlan 业务作用：在固定原配置上完成整份策略、唯一来源及预算预检，诊断退出后再复验交付期限。
// 参数说明：
// - ctx：原调用预算及显式任务关联。
// - source：任何宿主回调前捕获的原求值结果。
// - version：原快照版本，独立Resolution入口为零。
// 返回：仅完整验证且诊断后仍有原预算才交付计划；外部错误保持原引用，不执行其方法。
func parseOAuthPlan(ctx context.Context, source *naml.Resolution, version uint64) (plan *OAuthPlan, err error) {
	defer func() {
		observeOAuthConfig(ctx, version, plan != nil && err == nil, err)
		if plan != nil && err == nil {
			// 同步日志也属于实际准备责任，日志停顿不能让已取消或过期的调用取得新装配资格。
			if failure := oauthConfigContext(ctx); failure != nil {
				plan, err = nil, failure
			}
		}
	}()
	if err := oauthConfigContext(ctx); err != nil {
		return nil, err
	}
	value, found, err := source.Lookup(metricsBorrowContext{Context: ctx}, "auth")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	if !found {
		return nil, ErrOAuthConfigInvalid
	}
	options, kind, err := parseOAuthConfigObject(ctx, value)
	if err != nil {
		return nil, err
	}
	if err := oauthConfigContext(ctx); err != nil {
		return nil, err
	}
	return &OAuthPlan{state: &oauthPlanState{fields: OAuthPlanFields{
		SnapshotVersion: version,
		Source:          kind,
		Options:         options,
	}}}, nil
}

// parseOAuthConfigObject 业务作用：严格投影固定auth字段与三种互斥来源，完整声明通过后才保留可装配策略。
// 参数说明：
// - ctx：逐字段及内联公钥编码的原预算。
// - value：原auth独立节点，不接受字符串化对象或null。
// 返回：固定原策略及来源种类；所有字段均验证类型和硬上限，不因静态来源而忽略非法网络声明。
func parseOAuthConfigObject(ctx context.Context, value any) (OAuthOptions, OAuthSource, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) > 13 {
		return OAuthOptions{}, "", ErrOAuthConfigInvalid
	}
	options := DefaultOAuthOptions()
	options.Refresh.RefreshInterval = 300 * time.Second
	options.Policy.LeewaySeconds = 60
	for name, value := range object {
		if err := oauthConfigContext(ctx); err != nil {
			return OAuthOptions{}, "", err
		}
		switch name {
		case "issuer", "audience", "jwks_uri", "metadata_uri":
			text, ok := value.(string)
			if !ok {
				return OAuthOptions{}, "", ErrOAuthConfigInvalid
			}
			switch name {
			case "issuer":
				options.Policy.ExpectedIssuer = text
			case "audience":
				options.Policy.ExpectedAudience = text
			default:
				if len(text) > oauth.MaxRemoteURLBytes {
					return OAuthOptions{}, "", ErrOAuthConfigCapacity
				}
				if strings.TrimSpace(text) == "" {
					text = ""
				}
				if name == "jwks_uri" {
					options.Refresh.Source.URI = text
				} else {
					options.MetadataURI = text
				}
			}
		case "allowed_algorithms", "jwks_allowed_hosts":
			list, ok := value.([]any)
			limit := oauth.MaxAllowedHosts
			if name == "allowed_algorithms" {
				limit = 1
			}
			if !ok || len(list) > limit {
				return OAuthOptions{}, "", ErrOAuthConfigInvalid
			}
			texts := make([]string, len(list))
			for index, child := range list {
				text, ok := child.(string)
				if !ok || len(text) > 253 {
					return OAuthOptions{}, "", ErrOAuthConfigInvalid
				}
				texts[index] = text
			}
			if name == "allowed_algorithms" {
				options.Policy.AllowedAlgorithms = texts
			} else {
				options.Refresh.Source.AllowedHosts = texts
			}
		case "jwks":
			body, err := encodeOAuthKeys(ctx, value)
			if err != nil {
				return OAuthOptions{}, "", err
			}
			keys, err := oauth.NewKeySet(body)
			if err != nil {
				return OAuthOptions{}, "", ErrOAuthConfigInvalid
			}
			options.Keys = keys
		default:
			if err := parseOAuthConfigBudget(name, value, &options); err != nil {
				return OAuthOptions{}, "", err
			}
		}
	}
	if oauth.ValidateTokenPolicy(options.Policy) != nil || oauth.ValidateRemoteHosts(options.Refresh.Source.AllowedHosts) != nil || options.Refresh.MaxAge <= options.Refresh.RefreshInterval {
		return OAuthOptions{}, "", ErrOAuthConfigInvalid
	}
	count, kind := 0, OAuthSource("")
	refresh := options.Refresh
	if options.Keys != nil {
		count++
		kind = OAuthStaticSource
		ids, _ := options.Keys.KeyIDs()
		if len(ids) > options.Refresh.Source.MaxKeys {
			return OAuthOptions{}, "", ErrOAuthConfigInvalid
		}
	}
	if options.Refresh.Source.URI != "" {
		count++
		kind = OAuthJWKSURLSource
	}
	if options.MetadataURI != "" {
		count++
		kind = OAuthMetadataSource
		refresh.Source.URI = options.MetadataURI
	}
	// 完整来源与策略一次裁决，任何其它合法字段都不能掩盖缺失或并存的信任材料。
	if count != 1 || kind != OAuthStaticSource && oauth.ValidateKeyRefresherOptions(refresh) != nil {
		return OAuthOptions{}, "", ErrOAuthConfigInvalid
	}
	return options, kind, nil
}

// parseOAuthConfigBudget 业务作用：以原生整数解析认证预算，在单位乘法与int转换前限定完整硬上限。
// 参数说明：
// - name：当前auth固定字段名，未知字段拒绝。
// - value：Resolution归一化标量，拒绝字符串数字、浮点、布尔和null。
// - options：本轮尚未交付的独立候选。
// 返回：单项合法时更新候选；失败整体计划被丢弃，不创建计时器或取得资源。
func parseOAuthConfigBudget(name string, value any, options *OAuthOptions) error {
	minimum, maximum := uint64(1), uint64(oauth.MaxRemoteTimeout/time.Second)
	switch name {
	case "leeway_secs":
		minimum, maximum = 0, 3600
	case "jwks_timeout_ms":
		maximum = 60000
	case "jwks_max_bytes":
		maximum = oauth.MaxJWKSBytes
	case "jwks_max_keys":
		maximum = oauth.MaxKeys
	case "jwks_refresh_secs", "jwks_stale_secs":
	default:
		return ErrOAuthConfigInvalid
	}
	number, ok := metricsScrapeInteger(value, minimum, maximum)
	if !ok {
		return ErrOAuthConfigInvalid
	}
	switch name {
	case "leeway_secs":
		options.Policy.LeewaySeconds = number
	case "jwks_timeout_ms":
		options.Refresh.Source.Timeout = time.Duration(number) * time.Millisecond
	case "jwks_max_bytes":
		options.Refresh.Source.MaxResponseBytes = int(number)
	case "jwks_max_keys":
		options.Refresh.Source.MaxKeys = int(number)
	case "jwks_refresh_secs":
		options.Refresh.RefreshInterval = time.Duration(number) * time.Second
	case "jwks_stale_secs":
		options.Refresh.MaxAge = time.Duration(number) * time.Second
	}
	return nil
}

// oauthConfigContext 业务作用：在认证计划交付边界复验原取消和实际期限，不以延迟通知续长装配资格。
// 参数说明：
// - ctx：原预算，nil不取得任何准备资格。
// 返回：原错误不展开，真实期限到达时固定DeadlineExceeded；不调用错误链或记录context内容。
func oauthConfigContext(ctx context.Context) error {
	if ctx == nil {
		return ErrOAuthConfigInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, exists := ctx.Deadline(); exists && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// Fields 业务作用：显式交付原认证声明的独立投影，不把计划当作已取钥、已安装或可变策略目录。
// 参数说明: 无。
// 返回：原快照版本、唯一来源及独立选项；零值拒绝，修改返回数组或公钥句柄不改变原计划。
func (p *OAuthPlan) Fields() (OAuthPlanFields, error) {
	if p == nil || p.state == nil {
		return OAuthPlanFields{}, ErrOAuthConfigInvalid
	}
	fields := p.state.fields
	fields.Options.Policy.AllowedAlgorithms = append([]string(nil), fields.Options.Policy.AllowedAlgorithms...)
	fields.Options.Refresh.Source.AllowedHosts = append([]string(nil), fields.Options.Refresh.Source.AllowedHosts...)
	if fields.Options.Keys != nil {
		keys := *fields.Options.Keys
		fields.Options.Keys = &keys
	}
	return fields, nil
}

// Component 业务作用：把原冻结认证计划与宿主原应用依赖、就绪及TLS根显式装配成单应用组件。
// 参数说明：
// - bindings：空名称使用auth，宿主显式直接依赖、同应用Readiness和可选受信CA池；不从配置文本装载证书。
// 返回：独立生命周期组件；不联网或安装HTTP，完整准备及首拉仍由原应用Start承担，声明变更需要新组件。
func (p *OAuthPlan) Component(bindings OAuthPlanBindings) (Component, error) {
	fields, err := p.Fields()
	if err != nil {
		return Component{}, err
	}
	options := fields.Options
	if bindings.Name != "" {
		options.Name = bindings.Name
	}
	options.Dependencies = bindings.Dependencies
	options.Readiness = bindings.Readiness
	options.Refresh.Source.RootCAs = bindings.RootCAs
	return NewOAuthComponent(options)
}

// String 业务作用：默认格式化不展开原认证策略、公钥、来源地址或配置正文。
// 参数说明: 无。
// 返回：固定类型标识，不访问配置或网络。
func (p OAuthPlan) String() string {
	return "napp.OAuthPlan"
}

// GoString 业务作用：详细格式化同样保持原认证材料私有。
// 参数说明: 无。
// 返回：固定类型标识。
func (p OAuthPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构化日志不隐式展开认证声明或可枚举材料。
// 参数说明: 无。
// 返回：固定摘要，不读取字段或执行取钥。
func (p OAuthPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// observeOAuthConfig 业务作用：按固定类别记录认证计划验证及拒绝，不执行任意错误方法或输出信任材料。
// 参数说明：
// - ctx：原显式任务关联，nil只用于非法输入诊断。
// - version：原配置快照版本，不等于运行公钥代次。
// - completed：整份计划已经通过验证，不代表后续安装或最终交付成功。
// - err：原失败引用，只比较固定哨兵，不格式化或检查错误链。
// 返回：验证INFO、非法/容量/期限WARN、取消INFO及来源/异常ERROR，六个固定有限事件源。
func observeOAuthConfig(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range oauthConfigFaults {
			if event := oauthConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "OAuth configuration validation recovered", "operation", "oauth_plan_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "OAuth configuration validated", "operation", "oauth_plan_validated", "version", version)
		return
	}
	category, reason, level := 4, "source", slog.LevelError
	switch err {
	case ErrOAuthConfigInvalid, ErrConfigSnapshotInvalid:
		category, reason, level = 0, "invalid", slog.LevelWarn
	case context.Canceled:
		category, reason, level = 1, "canceled", slog.LevelInfo
	case context.DeadlineExceeded:
		category, reason, level = 2, "deadline_exceeded", slog.LevelWarn
	case ErrOAuthConfigCapacity:
		category, reason, level = 3, "capacity", slog.LevelWarn
	case nil:
		category, reason = 5, "abnormal_exit"
	}
	if event := oauthConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "OAuth configuration rejected", "operation", "oauth_plan_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
