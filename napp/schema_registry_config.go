package napp

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nafka"
)

const schemaRegistriesConfigPath = "schema_registries"

// ErrSchemaRegistrySecret 表示该 Registry 的同代认证或 TLS 材料不可用。
var ErrSchemaRegistrySecret = errors.New("napp: schema registry credential unavailable")

// SchemaRegistriesPlan 固定启用定义及其材料来源，不物化凭据或创建连接。
type SchemaRegistriesPlan struct {
	snapshot *ConfigSnapshot
	specs    []schemaRegistrySpec
}

type schemaRegistrySpec struct {
	name     string
	options  nafka.ConfluentRegistryOptions
	bearer   string
	username string
	password string
	tls      bool
	ca       string
	identity string
}

// SchemaRegistriesPlan 业务作用：从一份原配置同时固定 Registry 定义和随后准备时使用的材料代次。
// 参数说明：
// - ctx：节点读取和整批字段验证共享的期限。
// 返回：严格验证后的启用目录。根缺失时为空目录，非法配置拒绝整组，不读取材料或连接远端。
func (s *ConfigSnapshot) SchemaRegistriesPlan(ctx context.Context) (*SchemaRegistriesPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		return nil, ErrConfigSnapshotInvalid
	}
	if ctx == nil {
		return nil, ErrSchemaRegistryPlan
	}
	snapshot := *s
	value, exists, err := snapshot.Lookup(ctx, schemaRegistriesConfigPath)
	if err != nil {
		return nil, err
	}
	var specs []schemaRegistrySpec
	if exists {
		specs, err = parseSchemaRegistries(ctx, value)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &SchemaRegistriesPlan{
		snapshot: &snapshot,
		specs:    specs,
	}, nil
}

// Names 业务作用：交付启用 Registry 的确切名称，供应用业务显式选择。
// 参数说明: 无。
// 返回：按名称排序的独立副本，不展开地址或凭据。
func (p *SchemaRegistriesPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}

// SecretIDs 业务作用：给宿主提供启用 Registry 引用的材料身份，便于授予恰当的原来源读取权限。
// 参数说明: 无。
// 返回：去重排序的身份副本，禁用计划没有材料权限。
func (p *SchemaRegistriesPlan) SecretIDs() []string {
	if p == nil {
		return nil
	}
	var ids []string
	for _, spec := range p.specs {
		for _, id := range []string{spec.bearer, spec.password, spec.ca, spec.identity} {
			if id != "" {
				ids = append(ids, id)
			}
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// Initializer 业务作用：在应用实际准备期间才从冻结代次读取凭据，并接入原命名 Registry 生命周期。
// 参数说明: 无。
// 返回：可供 Service 和有限 Batch 使用的初始化器；缺少计划时拒绝。
func (p *SchemaRegistriesPlan) Initializer() (Initializer, error) {
	if p == nil || p.snapshot == nil {
		return Initializer{}, ErrSchemaRegistryPlan
	}
	snapshot := p.snapshot
	plans := make([]schemaRegistryDefinition, 0, len(p.specs))
	for _, spec := range p.specs {
		plans = append(plans, schemaRegistryDefinition{
			name: spec.name,
			open: func(ctx context.Context) (*nafka.ConfluentSchemaRegistry, error) {
				return spec.open(ctx, snapshot)
			},
		})
	}
	return schemaRegistriesInitializer(plans), nil
}

// String 业务作用：普通诊断不展开 Registry 配置和材料身份。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p SchemaRegistriesPlan) String() string {
	return "napp.SchemaRegistriesPlan"
}

// GoString 业务作用：调试格式保持同一计划隐私边界。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p SchemaRegistriesPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构化日志只显示计划类型。
// 参数说明: 无。
// 返回：不展开内部配置的固定字符串值。
func (p SchemaRegistriesPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// parseSchemaRegistries 业务作用：检查整组定义的结构及名称额度，只有显式启用项取得连接与材料资格。
// 参数说明：
// - ctx：整个目录的共同取消范围。
// - value：配置中存在的 schema_registries 原节点。
// 返回：按名称排序的启用定义。非映射、未知字段、错误类型和无效身份拒绝。
func parseSchemaRegistries(ctx context.Context, value any) ([]schemaRegistrySpec, error) {
	fields, ok := value.(map[string]any)
	if !ok || len(fields) > maxApplicationSchemaRegistries {
		return nil, ErrSchemaRegistryPlan
	}
	specs := make([]schemaRegistrySpec, 0, len(fields))
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseSchemaRegistry(fields[name])
		if err != nil {
			return nil, err
		}
		if enabled {
			if !validSchemaRegistryName(name) {
				return nil, ErrSchemaRegistryPlan
			}
			spec.name = name
			specs = append(specs, spec)
		}
	}
	return specs, nil
}

// parseSchemaRegistry 业务作用：严格解析单个计划，使禁用配置只参与结构校验，启用配置才取得认证和预算资格。
// 参数说明：
// - value：本名称下的原配置节点。
// 返回：有效启用计划或禁用状态。含糊认证、非 secret:// 材料、超量和未知键均拒绝启用。
func parseSchemaRegistry(value any) (schemaRegistrySpec, bool, error) {
	fields, ok := value.(map[string]any)
	if !ok {
		return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
	}
	endpoint, ok := fields["endpoint"].(string)
	if !ok {
		return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
	}
	options := nafka.DefaultConfluentRegistryOptions(endpoint)
	var enabled, autoRegister, tls bool
	var bearer, username, password, ca, identity *string
	timeout := uint64(options.RequestTimeout / time.Millisecond)
	response, cache, pending := uint64(options.MaxResponseBytes), uint64(options.CacheCapacity), uint64(options.MaxPendingLookups)
	flags := map[string]*bool{
		"enabled":       &enabled,
		"auto_register": &autoRegister,
	}
	auth := map[string]**string{
		"bearer":   &bearer,
		"username": &username,
		"password": &password,
	}
	numbers := map[string]*uint64{
		"request_timeout_ms":  &timeout,
		"max_response_bytes":  &response,
		"cache_capacity":      &cache,
		"max_pending_lookups": &pending,
	}
	for key, raw := range fields {
		switch {
		case key == "endpoint":
		case key == "tls":
			if raw != nil {
				var err error
				ca, identity, err = parseSchemaRegistryTLS(raw)
				if err != nil {
					return schemaRegistrySpec{}, false, err
				}
				tls = true
			}
		case flags[key] != nil:
			flag, ok := raw.(bool)
			if !ok {
				return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
			}
			*flags[key] = flag
		case auth[key] != nil:
			if raw != nil {
				text, ok := raw.(string)
				if !ok {
					return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
				}
				*auth[key] = &text
			}
		case numbers[key] != nil:
			if raw != nil {
				number, ok := configUnsigned(raw)
				if !ok {
					return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
				}
				*numbers[key] = number
			}
		default:
			return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
		}
	}
	if !enabled {
		// 禁用项只验证结构，不把凭据或连接边界解释成这次运行的权限。
		return schemaRegistrySpec{}, false, nil
	}
	if timeout < 1 || timeout > 300000 || response < 1 || response > httpclient.MaxResponseBytes ||
		cache < 1 || cache > 65536 || pending < 1 || pending > 65536 {
		return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
	}
	if (username == nil) != (password == nil) || bearer != nil && username != nil {
		// 认证域只能有一个明确来源，禁止选择两组材料中的任意一组来继续启动。
		return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
	}
	options.RequestTimeout = time.Duration(timeout) * time.Millisecond
	options.MaxResponseBytes = int(response)
	options.CacheCapacity = int(cache)
	options.MaxConcurrentRequests = min(int(cache), httpclient.MaxInFlight)
	options.MaxPendingLookups = int(pending)
	options.AutoRegister = autoRegister
	spec := schemaRegistrySpec{
		options: options,
		tls:     tls,
	}
	if username != nil {
		spec.username = *username
	}
	for _, entry := range []struct {
		value  *string
		target *string
	}{
		{
			value:  bearer,
			target: &spec.bearer,
		},
		{
			value:  password,
			target: &spec.password,
		},
		{
			value:  ca,
			target: &spec.ca,
		},
		{
			value:  identity,
			target: &spec.identity,
		},
	} {
		if entry.value == nil {
			continue
		}
		id, prefixed := strings.CutPrefix(*entry.value, "secret://")
		if !prefixed || !validApplicationSecretID(id) {
			// 只允许原快照的材料身份，配置正文不能作为实际认证凭据或外部材料路径。
			return schemaRegistrySpec{}, false, ErrSchemaRegistryPlan
		}
		*entry.target = id
	}
	return spec, true, nil
}

// parseSchemaRegistryTLS 业务作用：只接受归属于 Registry 的信任根和客户端身份字段。
// 参数说明：
// - value：原 tls 对象，已由外层区分缺失与显式空值。
// 返回：两个可选的材料引用；其它字段、类型或结构拒绝。
func parseSchemaRegistryTLS(value any) (ca, identity *string, err error) {
	fields, ok := value.(map[string]any)
	if !ok {
		return nil, nil, ErrSchemaRegistryPlan
	}
	for key, raw := range fields {
		if key != "ca" && key != "identity" {
			return nil, nil, ErrSchemaRegistryPlan
		}
		if raw == nil {
			continue
		}
		text, ok := raw.(string)
		if !ok {
			return nil, nil, ErrSchemaRegistryPlan
		}
		if key == "ca" {
			ca = &text
		} else {
			identity = &text
		}
	}
	return ca, identity, nil
}
