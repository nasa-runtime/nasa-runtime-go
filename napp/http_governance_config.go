package napp

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"slices"
	"strings"
	"time"

	"nasa/naauthz"
	"nasa/nabudget"
	"nasa/naml"
	"nasa/naweb"
)

var ErrHTTPGovernancePlan = errors.New("napp: invalid server HTTP governance configuration")

var httpGovernanceFields = []string{
	"enabled",
	"health",
	"trace",
	"request_body_limit_bytes",
	"mapping_readiness_critical",
	"context_path",
	"context-path",
	"max_inflight_requests",
	"overload_retry_after_secs",
	"request_deadline_ms",
	"cors",
	"trusted_proxies",
	"compression",
	"rate_limit",
	"authz_unmatched_route",
	"authz-unmatched-route",
}

// HTTPGovernancePlan 冻结同一配置快照中由授权 HTTP 入口使用的治理声明。
type HTTPGovernancePlan struct {
	declaration map[string]any
	options     *HTTPGovernanceOptions
}

type httpGovernanceFileConfig struct {
	Enabled         *bool                `naml:"enabled"`
	Health          *bool                `naml:"health"`
	Trace           *bool                `naml:"trace"`
	BodyLimit       *uint64              `naml:"request_body_limit_bytes"`
	MappingCritical *bool                `naml:"mapping_readiness_critical"`
	ContextPath     *string              `naml:"context_path"`
	ContextAlias    *string              `naml:"context-path"`
	MaxInFlight     *uint64              `naml:"max_inflight_requests"`
	RetryAfter      *uint64              `naml:"overload_retry_after_secs"`
	Deadline        *uint64              `naml:"request_deadline_ms"`
	CORS            *httpGovernanceCORS  `naml:"cors"`
	Proxies         []string             `naml:"trusted_proxies,optional"`
	Compression     *httpGovernanceGzip  `naml:"compression"`
	Local           *httpGovernanceLimit `naml:"rate_limit"`
	Unmatched       *string              `naml:"authz_unmatched_route"`
	PolicyAlias     *string              `naml:"authz-unmatched-route"`
}

type httpGovernanceCORS struct {
	Enabled          bool     `naml:"enabled,optional"`
	AllowedOrigins   []string `naml:"allowed_origins,optional"`
	AllowCredentials bool     `naml:"allow_credentials,optional"`
	AllowedMethods   *string  `naml:"allowed_methods"`
	AllowedHeaders   *string  `naml:"allowed_headers"`
	MaxAgeSeconds    *uint64  `naml:"max_age_secs"`
}

type httpGovernanceGzip struct {
	Enabled bool    `naml:"enabled,optional"`
	Minimum *uint16 `naml:"min_size_bytes"`
}

type httpGovernanceLimit struct {
	Enabled bool    `naml:"enabled,optional"`
	Rate    *uint32 `naml:"requests_per_second"`
	Burst   *uint32 `naml:"burst"`
}

// HTTPGovernancePlan 从明确的 server 字段构造单代 HTTP 应用治理。
//
// 业务作用：在准备授权入口前校验可影响来源、缓存和接流的字段；同一快照的其它服务配置由其宿主消费。
// 参数说明:
//   - ctx：读原配置和验证全部治理字段的共同期限。
//
// 返回：绑定当前启动定义的计划；无 server 声明时使用默认治理，字段非法或调用结束时返回错误。
func (s *ConfigSnapshot) HTTPGovernancePlan(ctx context.Context) (*HTTPGovernancePlan, error) {
	if ctx == nil {
		return nil, ErrHTTPGovernancePlan
	}
	node, exists, err := s.Lookup(ctx, serverConfigPath)
	if err != nil {
		return nil, err
	}
	fields, mapping := node.(map[string]any)
	if exists && !mapping {
		return nil, ErrHTTPGovernancePlan
	}
	declaration := selectStartupConfigFields(fields, httpGovernanceFields)
	// 两种键指向同一授权裁决；即使一项为 null，也不允许有歧义的双重声明。
	if _, canonical := declaration["authz_unmatched_route"]; canonical {
		if _, alias := declaration["authz-unmatched-route"]; alias {
			return nil, ErrHTTPGovernancePlan
		}
	}
	if !strictHTTPGovernanceFields(declaration) {
		return nil, ErrHTTPGovernancePlan
	}
	binder, err := naml.NewBinder(naml.BindOptions{})
	if err != nil {
		return nil, err
	}
	var source httpGovernanceFileConfig
	if _, err := binder.Bind(ctx, declaration, &source); err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return nil, canceled
		}
		return nil, ErrHTTPGovernancePlan
	}
	options, err := source.options()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &HTTPGovernancePlan{
		declaration: declaration,
		options:     options,
	}, nil
}

// strictHTTPGovernanceFields 保留原 server 声明的标量类型及空值语义。
//
// 业务作用：权限开关、次数和期限只能来自同类型的显式配置；禁止把任意文本转换成可接流政策。
// 参数说明:
//   - fields：当前已选治理字段及其嵌套对象，不含宿主其它配置。
//
// 返回：字段类型合规时为 true；绑定器仍负责各对象的实际键目录和数字宽度。
func strictHTTPGovernanceFields(fields map[string]any) bool {
	for name, value := range fields {
		valid := false
		switch name {
		case "enabled", "health", "trace", "mapping_readiness_critical", "allow_credentials":
			_, valid = value.(bool)
		case "max_inflight_requests", "request_deadline_ms", "request_body_limit_bytes":
			_, valid = configUnsigned(value)
			valid = valid || value == nil
		case "overload_retry_after_secs", "max_age_secs", "min_size_bytes", "requests_per_second", "burst":
			_, valid = configUnsigned(value)
		case "allowed_methods", "allowed_headers", "context_path", "context-path":
			_, valid = value.(string)
		case "authz_unmatched_route", "authz-unmatched-route":
			_, valid = value.(string)
			valid = valid || value == nil
		case "allowed_origins", "trusted_proxies":
			var list []any
			list, valid = value.([]any)
			for _, item := range list {
				if _, text := item.(string); !text {
					return false
				}
			}
		case "cors", "compression", "rate_limit":
			if object, ok := value.(map[string]any); ok {
				valid = strictHTTPGovernanceFields(object)
			}
		}
		if !valid {
			return false
		}
	}
	return true
}

// options 将已核对的原配置值转换为授权应用消费的精确输入。
//
// 业务作用：冻结默认策略和原显式可选值，约束期限转换与可信代理解析的安全域。
// 参数说明: 无。
// 返回：可用于新授权入口的选项，明确关闭 server 时返回 nil；非法启用值返回固定错误。
func (source httpGovernanceFileConfig) options() (*HTTPGovernanceOptions, error) {
	options := &HTTPGovernanceOptions{
		HealthProbes:             httpGovernanceValue(source.Health, true),
		Trace:                    httpGovernanceValue(source.Trace, false),
		MappingReadinessCritical: httpGovernanceValue(source.MappingCritical, false),
		configuredUnmatched:      new(naauthz.UnmatchedRoutePolicy),
	}
	if source.ContextPath != nil || source.ContextAlias != nil {
		mount, ok := resolveFileHTTPMount(source.ContextPath, source.ContextAlias)
		if !ok {
			return nil, ErrHTTPGovernancePlan
		}
		options.policyContextPath = &mount
	}
	unmatched := source.Unmatched
	if unmatched == nil {
		unmatched = source.PolicyAlias
	}
	if unmatched != nil {
		policy, err := naauthz.ParseUnmatchedRoutePolicy(*unmatched)
		if err != nil {
			return nil, ErrHTTPGovernancePlan
		}
		*options.configuredUnmatched = policy
	}
	if source.BodyLimit != nil {
		if *source.BodyLimit == 0 || *source.BodyLimit > math.MaxInt64 {
			return nil, ErrHTTPGovernancePlan
		}
		options.RequestBodyLimit = int64(*source.BodyLimit)
	}
	if source.Deadline != nil {
		if *source.Deadline == 0 || *source.Deadline > uint64(nabudget.MaxRequestDuration/time.Millisecond) {
			return nil, ErrHTTPGovernancePlan
		}
		options.RequestDeadline = time.Duration(*source.Deadline) * time.Millisecond
	}
	if source.MaxInFlight != nil {
		if *source.MaxInFlight == 0 || *source.MaxInFlight > uint64(^uint(0)>>3) {
			return nil, ErrHTTPGovernancePlan
		}
		options.LoadShed = &HTTPLoadShedOptions{
			MaxInFlight:       int(*source.MaxInFlight),
			RetryAfterSeconds: httpGovernanceValue(source.RetryAfter, uint64(1)),
		}
	}
	proxies, err := parseHTTPGovernanceProxies(source.Proxies)
	if err != nil {
		return nil, err
	}
	if source.Local != nil && source.Local.Enabled {
		rate := httpGovernanceValue(source.Local.Rate, uint32(10))
		burst := httpGovernanceValue(source.Local.Burst, uint32(20))
		if rate == 0 || burst == 0 {
			return nil, ErrHTTPGovernancePlan
		}
		options.LocalRateLimit = &LocalRateLimitOptions{
			RequestsPerSecond: float64(rate),
			Burst:             float64(burst),
			TrustedProxies:    proxies,
		}
	}
	if source.Compression != nil && source.Compression.Enabled {
		minimum := httpGovernanceValue(source.Compression.Minimum, uint16(1024))
		if minimum == 0 {
			return nil, ErrHTTPGovernancePlan
		}
		options.GzipMinimum = &minimum
	}
	if source.CORS != nil && source.CORS.Enabled {
		options.CORS = &HTTPCORSOptions{
			AllowedOrigins:   slices.Clone(source.CORS.AllowedOrigins),
			AllowCredentials: source.CORS.AllowCredentials,
			AllowedMethods:   httpGovernanceValue(source.CORS.AllowedMethods, "GET,POST,PUT,PATCH,DELETE,OPTIONS"),
			AllowedHeaders:   httpGovernanceValue(source.CORS.AllowedHeaders, "content-type,authorization"),
			MaxAgeSeconds:    httpGovernanceValue(source.CORS.MaxAgeSeconds, uint64(600)),
		}
		if _, err := NewHTTPCORS(*options.CORS); err != nil {
			return nil, ErrHTTPGovernancePlan
		}
	}
	if source.Enabled != nil && !*source.Enabled {
		// 即使部署停用监听，也先核对完整声明，避免非法策略混入可被重新启用的配置。
		return nil, nil
	}
	return options, nil
}

// httpGovernanceValue 在字段缺席时使用对应协议缺省。
//
// 业务作用：保留显式零阈值等有业务含义的配置，避免与省略混用。
// 参数说明:
//   - value：当前同代配置中的可选值。
//   - fallback：该字段的固定缺省。
//
// 返回：确切原配置值，未声明时交付缺省。
func httpGovernanceValue[T any](value *T, fallback T) T {
	if value == nil {
		return fallback
	}
	return *value
}

// parseHTTPGovernanceProxies 收敛宿主明确授予的原可信代理地址。
//
// 业务作用：只从 IP 和 CIDR 产生可用于原 Go 入口的边界，避免模糊网段向真实客户端归属授予权威。
// 参数说明:
//   - declared：原 server.trusted_proxies 顺序列表。
//
// 返回：规范且不重复的有限列表；非法地址、区域、映射地址或超限时拒绝。
func parseHTTPGovernanceProxies(declared []string) ([]netip.Prefix, error) {
	prefixes := make([]netip.Prefix, 0, min(len(declared), naweb.MaxTrustedProxyPrefixes))
	seen := make(map[netip.Prefix]struct{})
	for _, item := range declared {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(item)
		if err != nil {
			address, addressErr := netip.ParseAddr(item)
			if addressErr != nil || address.Zone() != "" {
				return nil, ErrHTTPGovernancePlan
			}
			prefix = netip.PrefixFrom(address, address.BitLen())
		}
		if prefix.Addr().Is4In6() {
			return nil, ErrHTTPGovernancePlan
		}
		prefix = prefix.Masked()
		if _, duplicate := seen[prefix]; duplicate {
			continue
		}
		if len(prefixes) == naweb.MaxTrustedProxyPrefixes {
			return nil, ErrHTTPGovernancePlan
		}
		seen[prefix] = struct{}{}
		prefixes = append(prefixes, prefix)
	}
	return prefixes, nil
}

// Options 交付供授权组件冻结其原 HTTP 治理配置的独立值。
//
// 业务作用：宿主可以持有配置候选而不修改已验证计划或另一个应用的权限与容量。
// 参数说明: 无。
// 返回：全量独立选项副本；server 明确停用时返回 nil，未初始化计划返回配置错误。
func (p *HTTPGovernancePlan) Options() (*HTTPGovernanceOptions, error) {
	if p == nil || p.declaration == nil {
		return nil, ErrHTTPGovernancePlan
	}
	if p.options == nil {
		return nil, nil
	}
	options := *p.options
	if options.LoadShed != nil {
		load := *options.LoadShed
		options.LoadShed = &load
	}
	if options.LocalRateLimit != nil {
		local := *options.LocalRateLimit
		local.TrustedProxies = slices.Clone(local.TrustedProxies)
		options.LocalRateLimit = &local
	}
	if options.CORS != nil {
		cors := *options.CORS
		cors.AllowedOrigins = slices.Clone(cors.AllowedOrigins)
		options.CORS = &cors
	}
	if options.GzipMinimum != nil {
		gzip := *options.GzipMinimum
		options.GzipMinimum = &gzip
	}
	return &options, nil
}
