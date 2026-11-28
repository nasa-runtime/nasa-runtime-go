package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
)

const auditSinksConfigPath = "audit_sinks"

// ErrAuditSinkPlan 表示审计声明、驱动或 SQL 来源不符合应用合同。
var ErrAuditSinkPlan = errors.New("napp: invalid transactional audit sink plan")

// AuditSinksPlan 固定启动时的事务审计目录和 SQL 来源选择。
type AuditSinksPlan struct {
	specs       []auditSinkSpec
	declaration any
	exists      bool
}

type auditSinkSpec struct {
	name   string
	driver string
	source string
}

// AuditSinksPlan 业务作用：从同一个启动快照冻结事务审计名称、驱动及确切 SQL 来源。
// 参数说明：
// - ctx：整组配置复制及校验的启动预算。
// 返回：按名称排序的启用计划。缺失段表示空计划，任何坏声明拒绝整组，不读取数据库。
func (s *ConfigSnapshot) AuditSinksPlan(ctx context.Context) (*AuditSinksPlan, error) {
	if ctx == nil {
		return nil, ErrAuditSinkPlan
	}
	declaration, exists, err := s.Lookup(ctx, auditSinksConfigPath)
	if err != nil {
		return nil, err
	}
	specs := make([]auditSinkSpec, 0)
	if exists {
		fields, ok := declaration.(map[string]any)
		if !ok || len(fields) > 64 {
			return nil, ErrAuditSinkPlan
		}
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			spec, enabled, err := parseAuditSinkSpec(name, fields[name])
			if err != nil {
				return nil, err
			}
			if enabled {
				specs = append(specs, spec)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &AuditSinksPlan{
		specs:       specs,
		declaration: declaration,
		exists:      exists,
	}, nil
}

// parseAuditSinkSpec 业务作用：限定事务审计只使用已声明的持久 SQL 后端，审计时机仍由业务决定。
// 参数说明：
// - name：配置中的原资源名称。
// - value：该名称的配置节点。
// 返回：启用项交付确切 SQL 来源，禁用项只检查配置结构。非法、未知后端或 Web 默认声明拒绝整批。
func parseAuditSinkSpec(name string, value any) (auditSinkSpec, bool, error) {
	spec := auditSinkSpec{
		name:   name,
		source: "default",
	}
	fields, ok := value.(map[string]any)
	if !ok {
		return auditSinkSpec{}, false, ErrAuditSinkPlan
	}
	var enabled, webDefault bool
	for key, value := range fields {
		switch key {
		case "enabled":
			enabled, ok = value.(bool)
		case "driver":
			if value != nil {
				spec.driver, ok = value.(string)
			}
		case "source":
			if value != nil {
				spec.source, ok = value.(string)
			}
		case "web_default":
			webDefault, ok = value.(bool)
		default:
			ok = false
		}
		if !ok {
			return auditSinkSpec{}, false, ErrAuditSinkPlan
		}
	}
	if !enabled {
		return auditSinkSpec{}, false, nil
	}
	if !validAuditSinkName(name) || !validResourceName(spec.source) || strings.TrimSpace(spec.source) != spec.source ||
		webDefault || spec.driver != "mysql" && spec.driver != "pgsql" {
		return auditSinkSpec{}, false, ErrAuditSinkPlan
	}
	return spec, true, nil
}

// validAuditSinkName 业务作用：统一配置和运行时对原审计资源名的精确匹配。
// 参数说明：
// - name：未经归一化的审计资源名称。
// 返回：最多 128 字节的合法非空名称时为真，首尾空白拒绝。
func validAuditSinkName(name string) bool {
	return len(name) <= 128 && strings.TrimSpace(name) == name && validResourceName(name)
}

// Names 业务作用：交付实际启用的事务审计身份以便宿主选择。
// 参数说明: 无。
// 返回：按名字排序的独立副本，空计划没有活动资源。
func (p *AuditSinksPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}

// Initializer 业务作用：将审计计划交给应用启动屏障，准备确切 SQL 来源上的同事务写入能力。
// 参数说明: 无。
// 返回：可复用的初始化声明，无效计划拒绝。原 SQL 来源和连接池的生命周期归宿主管理。
func (p *AuditSinksPlan) Initializer() (Initializer, error) {
	if p == nil || p.specs == nil {
		return Initializer{}, ErrAuditSinkPlan
	}
	plans := slices.Clone(p.specs)
	return Initializer{
		Name: AuditSinksInitializer,
		Kind: OneShotInitializer,
		Initialize: func(ctx context.Context, scope *Scope) error {
			return installAuditSinks(ctx, scope, plans)
		},
	}, nil
}
