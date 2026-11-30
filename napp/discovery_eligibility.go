package napp

import (
	"context"
	"errors"
)

const DiscoveryEligibilityResource = "discovery_eligibility"
const (
	defaultDiscoveryEligibilityRegistrations = 64
	maxDiscoveryEligibilityRegistrations     = 65536
)

var ErrDiscoveryEligibility = errors.New("napp: invalid discovery eligibility declaration")

// DiscoveryEligibilityOptions 选择实际注册计划所用的本地目标身份。
type DiscoveryEligibilityOptions struct {
	Name             string
	Registrations    []string
	MaxRegistrations int
}

// DiscoveryEligibility 读取同一应用已声明目标的本地接流资格。
type DiscoveryEligibility struct {
	app           *Application
	owner         string
	registrations map[string]struct{}
}

// NewDiscoveryEligibilityComponent 冻结注册探针可观察的原目标目录。
//
// 业务作用：注册中心确认必须消费本地业务资格，避免探针反向依赖需要该探针才能成立的远端确认。
// 参数说明:
//   - options：当前发现组件名、本地注册目标及目录容量，缺省名为 discovery，缺省容量为 64。
//
// 返回：发布同应用只读资格的组件。重复、非法或超额目标在准备前拒绝。
func NewDiscoveryEligibilityComponent(options DiscoveryEligibilityOptions) (Component, error) {
	if options.Name == "" {
		options.Name = "discovery"
	}
	if options.MaxRegistrations == 0 {
		options.MaxRegistrations = defaultDiscoveryEligibilityRegistrations
	}
	if !validResourceName(options.Name) || options.MaxRegistrations < 1 ||
		options.MaxRegistrations > maxDiscoveryEligibilityRegistrations || len(options.Registrations) > options.MaxRegistrations {
		return Component{}, ErrDiscoveryEligibility
	}
	registrations := make(map[string]struct{}, len(options.Registrations))
	for _, name := range options.Registrations {
		if _, exists := registrations[name]; exists || !validDiscoveryEligibilityName(name) {
			return Component{}, ErrDiscoveryEligibility
		}
		registrations[name] = struct{}{}
	}
	return Component{
		Name: options.Name,
		Prepare: func(ctx context.Context, scope *Scope) error {
			if ctx == nil || !validResourceScope(scope) || scope.directory.application == nil {
				return ErrResourceInvalid
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return Provide[*DiscoveryEligibility](scope, DiscoveryEligibilityResource, &DiscoveryEligibility{
				app:           scope.directory.application,
				owner:         scope.name,
				registrations: registrations,
			})
		},
	}, nil
}

// Qualified 同步观察指定注册目标的当前本地资格。
//
// 业务作用：只检查同一应用的生命周期和业务证据，过期或关键依赖失效时当次查询立即拒绝。
// 参数说明:
//   - registration：当前发现计划冻结的本地注册标识。
//
// 返回：目标存在且本地仍接流时为 true；不发起远端读写或授予持续有效的操作权。
func (source *DiscoveryEligibility) Qualified(registration string) bool {
	if !source.declares(registration) {
		return false
	}
	return source.app.admitReadyExcept(ReadinessContributor{}, source.owner, func() error {
		return nil
	}) == nil
}

// declares 核对注册目标是否来自同一不可变目录。
//
// 业务作用：目录缺席或名称未知时不为任意外部端点生成本地资格。
// 参数说明:
//   - registration：调用方提交的本地注册标识。
//
// 返回：同一应用绑定的原目录包含该目标时为 true。
func (source *DiscoveryEligibility) declares(registration string) bool {
	if source == nil || source.app == nil {
		return false
	}
	_, exists := source.registrations[registration]
	return exists
}

// validDiscoveryEligibilityName 核对能同时用于注册计划和 HTTP 探针的稳定标识。
//
// 业务作用：把输入限制到有界 ASCII，以便匹配能穿过注册中心 URL 的唯一业务名称。
// 参数说明:
//   - name：当前注册目标的固定本地标识。
//
// 返回：由字母或数字开头且仅含规定字符时为 true。
func validDiscoveryEligibilityName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for index := range len(name) {
		value := name[index]
		alphanumeric := value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9'
		if !alphanumeric && (index == 0 || value != '_' && value != '-') {
			return false
		}
	}
	return true
}
