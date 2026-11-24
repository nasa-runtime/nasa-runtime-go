package nadisc_consul

import (
	"context"
	"errors"
	"strings"

	"nasa/nadisc"
)

// RegistrationEvidence 区分确定缺席、运行但不健康、维护及可参与发现的固定实例。
type RegistrationEvidence string

const (
	RegistrationMissing   RegistrationEvidence = "missing"
	RegistrationUnhealthy RegistrationEvidence = "unhealthy"
	RegistrationDisabled  RegistrationEvidence = "disabled"
	RegistrationHealthy   RegistrationEvidence = "healthy"
)

// Inspect 业务作用：只有固定 agent 和独立一致目录均证明同一注册健康时才交付就绪资格。
// 参数说明：
// - ctx：本次身份、检查和一致目录回查的原预算。
// - provider：与本注册绑定到同一数据中心和服务的授权读取来源。
// - service：读取来源中固定映射到本注册服务的本地别名。
// 返回：原 agent 缺席、仍在册但不健康、维护关闭或完整健康。范围、身份、权限及证据错误拒绝公布健康资格。
func (r *Registration) Inspect(ctx context.Context, provider *Provider, service string) (RegistrationEvidence, error) {
	if r == nil || r.state == nil || ctx == nil || provider == nil || provider.client == nil {
		return "", nadisc.ErrConfig
	}
	s := r.state
	if provider.options.Datacenter != s.agent.options.Datacenter || provider.options.Services[service] != s.service {
		// 其它读作用域的 passing 不能抵充本 agent 及本注册服务的目录证据。
		return "", nadisc.ErrAuthority
	}
	budget, cancel := context.WithTimeout(ctx, s.agent.options.Timeout)
	defer cancel()
	if err := s.acquire(budget); err != nil {
		return "", err
	}
	defer func() {
		<-s.gate
	}()
	check, err := s.verifyCheck(budget)
	switch {
	case errors.Is(err, ErrRegistrationMissing):
		return RegistrationMissing, nil
	case errors.Is(err, ErrCheckMissing):
		return RegistrationUnhealthy, nil
	case err != nil:
		return "", err
	}
	status, err := check.health()
	if err != nil {
		return "", err
	}
	if status != CheckPassing {
		// agent 已明确否定健康时，不采用目录延迟中的旧 passing 或等待查询失败。
		return RegistrationUnhealthy, nil
	}
	query, stop := context.WithTimeout(budget, provider.options.Timeout)
	defer stop()
	rows, _, err := provider.entries(query, s.service)
	if err != nil {
		return "", err
	}
	return s.directoryEvidence(rows)
}

// directoryEvidence 业务作用：从完整的一致读目录中核对本节点自有实例和检查，保留运维维护状态。
// 参数说明：
// - rows：同一数据中心内该服务已通过完整读取门禁的记录。
// 返回：同节点的当前自有实例健康、关闭或不健康；重复身份和不匹配的端点、归属或检查拒绝确权。
func (s *registrationState) directoryEvidence(rows []healthEntry) (RegistrationEvidence, error) {
	var member *healthEntry
	for i := range rows {
		row := &rows[i]
		if row.Node.ID != s.agent.node || row.Service.ID != s.id {
			continue
		}
		// Service ID 只在同一节点内唯一，有歧义时不能择一授予就绪。
		if member != nil || row.Node.Datacenter != "" && row.Node.Datacenter != s.agent.options.Datacenter {
			return "", nadisc.ErrEvidence
		}
		member = row
	}
	if member == nil {
		return RegistrationUnhealthy, nil
	}
	// agent 读到原服务并不代表目录已经传播完成，发布端点和 owner 必须在目录单独成立。
	if err := s.verifyRegistration(member.Service); err != nil {
		return "", err
	}
	present := make(map[string]struct{}, len(member.Checks))
	own, maintenance := false, false
	kind := s.checkType()
	for _, check := range member.Checks {
		_, duplicate := present[check.ID]
		if duplicate || check.ID == "" || check.ServiceID != "" && check.ServiceID != s.id {
			return "", nadisc.ErrEvidence
		}
		present[check.ID] = struct{}{}
		if check.ID == s.checkID {
			if check.ServiceID != s.id || check.Type != kind {
				return "", ErrCheckConflict
			}
			own = true
		}
		maintenance = maintenance || check.ID == "_node_maintenance" || strings.HasPrefix(check.ID, "_service_maintenance:")
	}
	if maintenance {
		// 运维维护优先于本地自有检查和其它通过的检查，明确关闭对该实例的路由。
		return RegistrationDisabled, nil
	}
	if own && member.healthy() {
		return RegistrationHealthy, nil
	}
	return RegistrationUnhealthy, nil
}
