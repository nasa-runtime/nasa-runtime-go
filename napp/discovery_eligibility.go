package napp

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"
)

const DiscoveryEligibilityResource = "discovery_eligibility"
const (
	defaultDiscoveryEligibilityRegistrations = 64
	maxDiscoveryEligibilityRegistrations     = 65536
	discoveryStartupPrefix                   = "discovery.startup:"
	discoveryRegistrationPrefix              = "discovery.registration:"
)

var ErrDiscoveryEligibility = errors.New("napp: invalid discovery eligibility declaration")

// DiscoveryEligibilityOptions 选择实际注册计划所用的本地目标身份。
type DiscoveryEligibilityOptions struct {
	Name             string
	Registrations    []string
	MaxRegistrations int
	Managed          map[string]DiscoveryRegistrationReadiness
}

// DiscoveryRegistrationReadiness 分别声明远端启动确认和运行期确权对整体就绪的作用。
type DiscoveryRegistrationReadiness struct {
	StartupRequired   bool
	ReadinessCritical bool
}

// DiscoveryEligibility 读取同一应用已声明目标的本地接流资格。
type DiscoveryEligibility struct {
	app           *Application
	owner         string
	registrations map[string]struct{}
	managed       map[string]*discoveryRegistrationSignals
}

type discoveryRegistrationSignals struct {
	startup     ReadinessContributor
	observation ReadinessContributor
	policy      DiscoveryRegistrationReadiness
	claimed     atomic.Bool
	changed     chan struct{}
}

// NewDiscoveryEligibilityComponent 冻结注册探针可观察的原目标目录。
//
// 业务作用：注册中心确认必须消费本地业务资格，避免探针反向依赖需要该探针才能成立的远端确认。
// 参数说明:
//   - options：发现组件名、目标、目录容量及受管远端证据声明，缺省名为 discovery，缺省容量为 64。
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
	managed := make(map[string]DiscoveryRegistrationReadiness, len(options.Managed))
	for name, policy := range options.Managed {
		if _, exists := registrations[name]; !exists {
			return Component{}, ErrDiscoveryEligibility
		}
		managed[name] = policy
	}
	if len(managed) > MaxReadinessDependencies {
		return Component{}, ErrDiscoveryEligibility
	}
	return Component{
		Name:             options.Name,
		discoveryManaged: managed,
		Prepare: func(ctx context.Context, scope *Scope) error {
			if ctx == nil || !validResourceScope(scope) || scope.directory.application == nil {
				return ErrResourceInvalid
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			app := scope.directory.application
			signals, err := registerDiscoveryReadiness(app, scope, managed)
			if err != nil {
				return err
			}
			return Provide[*DiscoveryEligibility](scope, DiscoveryEligibilityResource, &DiscoveryEligibility{
				app:           app,
				owner:         scope.name,
				registrations: registrations,
				managed:       signals,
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
	return source.admit(registration, func() error {
		return nil
	}) == nil
}

// admit 在本地资格仍成立时接纳一次注册传输移交。
//
// 业务作用：把本地停机或依赖失权与发布写入线性化，远端确认继续由原发现组件独立核对。
// 参数说明:
//   - registration：当前组件冻结的原目标。
//   - submit：通过就绪门禁后在短保护区移交已准备的网络操作，不在锁内执行网络。
//
// 返回：同一目标仍有本地资格时执行移交，否则返回稳定拒绝。
func (source *DiscoveryEligibility) admit(registration string, submit func() error) error {
	if !source.declares(registration) {
		return ErrDiscoveryEligibility
	}
	return source.app.admitWithReadiness(true, ReadinessContributor{}, source.owner, submit)
}

// registerDiscoveryReadiness 为原发现组件批量登记远端注册证据。
//
// 业务作用：启动与运行确认分别裁决，全部证据仍属于同一个应从本地资格检查排除的远端来源。
// 参数说明:
//   - app：绑定资格目录的原应用。
//   - scope：原发现组件的准备作用域。
//   - managed：需要由注册 owner 发布证据的目标及其固定策略。
//
// 返回：逐目标可领取一次的发布句柄，或者未安装任何证据的失败。
func registerDiscoveryReadiness(app *Application, scope *Scope, managed map[string]DiscoveryRegistrationReadiness) (map[string]*discoveryRegistrationSignals, error) {
	if len(managed) == 0 {
		return nil, nil
	}
	names := make([]string, 0, len(managed))
	for name := range managed {
		names = append(names, name)
	}
	slices.Sort(names)
	definitions := make([]ReadinessDependency, 0, 2*len(names))
	for _, name := range names {
		policy := managed[name]
		if policy.StartupRequired {
			definitions = append(definitions, ReadinessDependency{
				Name:   discoveryStartupPrefix + name,
				Policy: ReadinessPolicy{AffectsReady: true, FailureThreshold: 1, RecoveryThreshold: 1},
			})
		}
		definitions = append(definitions, ReadinessDependency{
			Name:   discoveryRegistrationPrefix + name,
			Policy: ReadinessPolicy{AffectsReady: policy.ReadinessCritical, FailureThreshold: 1, RecoveryThreshold: 1},
		})
	}
	// 先让原 owner 原子登记全部项，失败时不能开放只完成一部分授权的注册目录。
	contributors, err := registerComponentReadiness(app, scope, definitions)
	if err != nil {
		return nil, err
	}
	signals := make(map[string]*discoveryRegistrationSignals, len(names))
	for _, name := range names {
		target := &discoveryRegistrationSignals{policy: managed[name]}
		if target.policy.StartupRequired {
			target.startup = contributors[0]
			target.startup.markStartupOutput()
			target.changed = app.discoveryChanged
			contributors = contributors[1:]
		}
		target.observation = contributors[0]
		target.observation.markStartupOutput()
		contributors = contributors[1:]
		signals[name] = target
	}
	return signals, nil
}

// confirmStartup 业务作用：将同一注册的首次远端健康证据交给原应用启动栈。
// 参数说明: 无。
// 返回：就绪目录更新成功后才解除启动等待；证据发布失败时保留等待及原错误。
func (signals *discoveryRegistrationSignals) confirmStartup() error {
	if err := signals.startup.Observe(DependencyReady, ReadinessHealthy); err != nil {
		return err
	}
	signals.notifyStartup()
	return nil
}

// observeRemoteReady 业务作用：以同一远端实例的有效期限更新证据，唤醒等待完整启动证据的应用。
// 参数说明：
// - deadline：原健康回查证明在本地可使用的截止时刻。
// 返回：实际证据发布成功后通知等待者，否则保留原错误。
func (signals *discoveryRegistrationSignals) observeRemoteReady(deadline time.Time) error {
	if err := signals.observation.ObserveReadyUntil(deadline); err != nil {
		return err
	}
	signals.notifyStartup()
	return nil
}

// notifyStartup 业务作用：合并本轮注册确认或续期通知，应用启动栈只使用目录内的实际证据裁决。
// 参数说明: 无。
// 返回：最多保留一个待处理信号，等待者缺席时不阻塞注册监督。
func (signals *discoveryRegistrationSignals) notifyStartup() {
	select {
	case signals.changed <- struct{}{}:
	default:
	}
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
