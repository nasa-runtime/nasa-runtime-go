package napp

import (
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"nasa/nalog"
)

const MaxReadinessDependencies = 256

var (
	ErrReadinessPlan        = errors.New("napp: invalid readiness plan")
	ErrReadinessObservation = errors.New("napp: invalid readiness observation")
	ErrReadinessMissing     = errors.New("napp: readiness contributor missing")
	ErrReadinessBound       = errors.New("napp: readiness registry already bound")
	ErrDependenciesNotReady = errors.New("napp: dependencies not ready")
)

type DependencyState uint8

const (
	DependencyUnknown DependencyState = iota
	DependencyReady
	DependencyDegraded
	DependencyNotReady
)

// ReadinessReason 是固定原因集合，不能把地址、配置值或原始错误作为就绪诊断。
type ReadinessReason uint8

const (
	ReadinessUnobserved ReadinessReason = iota
	ReadinessHealthy
	ReadinessProbeTimeout
	ReadinessWatchStale
	ReadinessUnavailable
	ReadinessDegraded
	ReadinessTLSCertificateExpiring
	ReadinessTLSCertificateExpired
	ReadinessRouteAuditFailed
	ReadinessGRPCAcceptStalled
)

// ReadinessPolicy 冻结关键性、连续观测阈值和新鲜度窗口；阈值必须大于零，StaleAfter零值禁用过期。
type ReadinessPolicy struct {
	AffectsReady      bool
	FailureThreshold  uint32
	RecoveryThreshold uint32
	StaleAfter        time.Duration
}

type ReadinessDependency struct {
	Component string
	Name      string
	Policy    ReadinessPolicy
}

type DependencySnapshot struct {
	Component    string
	Name         string
	State        DependencyState
	Reason       ReadinessReason
	AffectsReady bool
	Revision     uint64
}

// ReadinessSnapshot 只表达依赖的内存观测；空集合Ready不代表Application已启动。
type ReadinessSnapshot struct {
	RegistryID    uint64
	ApplicationID uint64
	Ready         bool
	Degraded      bool
	Entries       []DependencySnapshot
}

type readinessEntry struct {
	definition ReadinessDependency
	published  DependencyState
	reason     ReadinessReason
	successes  uint32
	failures   uint32
	observed   time.Time
	validUntil time.Time
	revision   uint64
	fault      nalog.EventGate

	startupOutput      bool
	registrationOutput bool
	startupChanged     chan<- struct{}
}

// ReadinessRegistry 聚合有界目录的就绪证据。私有目录可包含构造期固定条目，并在 Hosted 启动阶段接受登记。使用后不可复制。
type ReadinessRegistry struct {
	mu               *sync.RWMutex
	id               uint64
	applicationID    uint64
	entries          []*readinessEntry
	byName           map[string]int
	observationFault *nalog.EventGate
	lookupFault      *nalog.EventGate
}

// ReadinessContributor 只能更新交付时绑定的单项，复制句柄不创建新项或取得外部租约。
type ReadinessContributor struct {
	registry *ReadinessRegistry
	index    int
}

// NewReadinessRegistry 业务作用：在启动前冻结最多256个动态依赖及其阈值，防止运行期无限扩展健康目录。
// 参数说明：
// - dependencies：组件沿256字节资源身份规则，唯一名称沿128字节小写ASCII初始化身份规则，新鲜度最多365天。
// 返回：全部贡献项初始Unknown的独立注册表；非法名称、重复、零阈值或超限不发布部分目录。
func NewReadinessRegistry(dependencies []ReadinessDependency) (registry *ReadinessRegistry, err error) {
	defer func() {
		observeReadinessPlan(err)
	}()
	if len(dependencies) > MaxReadinessDependencies {
		return nil, ErrReadinessPlan
	}
	definitions := append([]ReadinessDependency(nil), dependencies...)
	for index := range definitions {
		item := &definitions[index]
		if !validResourceName(item.Component) || !validInitializerName(item.Name) || !validReadinessPolicy(item.Policy) {
			return nil, ErrReadinessPlan
		}
		item.Component, item.Name = strings.Clone(item.Component), strings.Clone(item.Name)
	}
	sort.Slice(definitions, func(i, j int) bool {
		return definitions[i].Name < definitions[j].Name
	})
	r := newReadinessRegistry(len(definitions))
	for index, item := range definitions {
		if _, exists := r.byName[item.Name]; exists {
			return nil, ErrReadinessPlan
		}
		r.byName[item.Name] = index
		r.entries[index] = &readinessEntry{definition: item}
	}
	applicationLogger.Info("readiness plan prepared", "operation", "readiness_plan_complete", "registry_id", r.id, "dependencies", len(r.entries))
	return r, nil
}

// newReadinessRegistry 业务作用：分配独立目录，供预声明或同应用启动时登记内建依赖。
// 参数说明：
// - length：入口已校验的初始槽位数；非零时由调用者填充后才发布目录。
// 返回：具有独立身份的目录，不执行诊断或外部操作。
func newReadinessRegistry(length int) *ReadinessRegistry {
	return &ReadinessRegistry{
		mu:               new(sync.RWMutex),
		id:               applicationSequence.Add(1),
		entries:          make([]*readinessEntry, length),
		byName:           make(map[string]int, length),
		observationFault: new(nalog.EventGate),
		lookupFault:      new(nalog.EventGate),
	}
}

// Contributor 业务作用：交付仅绑定现有贡献项的更新能力，不允许调用方更换策略或新增依赖。
// 参数说明：
// - name：构造期冻结的确切名称。
// 返回：固定句柄；名称不存在返回ErrReadinessMissing，空注册表对象返回ErrReadinessPlan。
func (r *ReadinessRegistry) Contributor(name string) (ReadinessContributor, error) {
	if r == nil || r.mu == nil {
		observeReadinessPlan(ErrReadinessPlan)
		return ReadinessContributor{}, ErrReadinessPlan
	}
	r.mu.RLock()
	index, exists := r.byName[name]
	r.mu.RUnlock()
	if !exists {
		observeReadinessCall(r, r.lookupFault, "readiness_lookup", ErrReadinessMissing)
		return ReadinessContributor{}, ErrReadinessMissing
	}
	observeReadinessCall(r, r.lookupFault, "readiness_lookup", nil)
	return ReadinessContributor{
		registry: r,
		index:    index,
	}, nil
}

// Snapshot 业务作用：使用同一单调时刻和内存读锁复验全部证据，读取时即排除过期租约及陈旧观测。
// 参数说明: 无。
// 返回：按名称排序的独立状态副本；关键Unknown/NotReady阻止就绪，非关键失败及任何Degraded使结果降级，不执行I/O。
func (r *ReadinessRegistry) Snapshot() ReadinessSnapshot {
	if r == nil || r.mu == nil {
		return ReadinessSnapshot{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	now := time.Now()
	result := ReadinessSnapshot{
		RegistryID:    r.id,
		ApplicationID: r.applicationID,
		Ready:         true,
		Entries:       make([]DependencySnapshot, 0, len(r.entries)),
	}
	for index := range r.entries {
		entry := r.entries[index]
		state, reason := entry.effectiveReadiness(now)
		if state == DependencyUnknown || state == DependencyNotReady {
			if entry.definition.Policy.AffectsReady {
				result.Ready = false
			} else {
				result.Degraded = true
			}
		} else if state == DependencyDegraded {
			result.Degraded = true
		}
		result.Entries = append(result.Entries, DependencySnapshot{
			Component:    entry.definition.Component,
			Name:         entry.definition.Name,
			State:        state,
			Reason:       reason,
			AffectsReady: entry.definition.Policy.AffectsReady,
			Revision:     entry.revision,
		})
	}
	sort.Slice(result.Entries, func(i, j int) bool {
		return result.Entries[i].Name < result.Entries[j].Name
	})
	return result
}

// String 业务作用：阻止通用格式化递归展开依赖名称与内部证据。
// 参数说明: 无。
// 返回：固定安全摘要。
func (r ReadinessRegistry) String() string {
	return "napp.ReadinessRegistry"
}

// GoString 业务作用：阻止详细格式化泄漏私有依赖目录。
// 参数说明: 无。
// 返回：固定安全摘要。
func (r ReadinessRegistry) GoString() string {
	return r.String()
}

// LogValue 业务作用：阻止结构化日志读取私有健康证据和名称。
// 参数说明: 无。
// 返回：固定安全字符串。
func (r ReadinessRegistry) LogValue() slog.Value {
	return slog.StringValue(r.String())
}

// String 业务作用：阻止格式化贡献者时展开其所属目录。
// 参数说明: 无。
// 返回：固定安全摘要。
func (c ReadinessContributor) String() string {
	return "napp.ReadinessContributor"
}

// GoString 业务作用：阻止详细格式化展开贡献者的更新能力。
// 参数说明: 无。
// 返回：固定安全摘要。
func (c ReadinessContributor) GoString() string {
	return c.String()
}

// LogValue 业务作用：阻止结构化日志递归展开贡献者。
// 参数说明: 无。
// 返回：固定安全字符串。
func (c ReadinessContributor) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
