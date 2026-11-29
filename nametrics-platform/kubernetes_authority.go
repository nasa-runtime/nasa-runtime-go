package nametrics_platform

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"nasa/nabase/httpclient"
)

var (
	// ErrKubernetesRequest 表示明确平台 API 调用未获确认。
	ErrKubernetesRequest = errors.New("nametrics-platform: Kubernetes platform request was not confirmed")
	// ErrResourceConflict 表示同一 Kubernetes 资源的乐观版本或创建冲突。
	ErrResourceConflict = errors.New("nametrics-platform: Kubernetes resource version conflict")
	// ErrKubernetesResponse 表示平台资源未提供可验证的归属、版本或字段。
	ErrKubernetesResponse = errors.New("nametrics-platform: invalid Kubernetes resource response")
)

// KubernetesOptions 固定平台 API、唯一授权范围及 Lease 写入预算。
type KubernetesOptions struct {
	Scope             *Scope
	Client            *httpclient.Client
	Endpoint          string
	Namespace         string
	ReconcileInterval time.Duration
	RequestTimeout    time.Duration
	LeaseDuration     time.Duration
	Token             func(context.Context) ([]byte, error)
}

// KubernetesAuthority 以同部署的 Kubernetes Lease 建立真实 owner 权威。
type KubernetesAuthority struct {
	state *kubernetesAuthorityState
}

type kubernetesAuthorityState struct {
	scope     *scopeState
	client    *httpclient.Client
	endpoint  string
	namespace string
	token     func(context.Context) ([]byte, error)
	timeout   time.Duration
	seconds   int64
	holder    string
	slot      chan struct{}
	closed    atomic.Bool
	leaseUID  string
}

type kubePlatformMetadata struct {
	Name            string            `json:"name"`
	Namespace       string            `json:"namespace"`
	UID             string            `json:"uid,omitempty"`
	ResourceVersion string            `json:"resourceVersion,omitempty"`
	Labels          map[string]string `json:"labels"`
}

type kubeLeaseSpec struct {
	Holder  string `json:"holderIdentity"`
	Seconds int64  `json:"leaseDurationSeconds"`
	Renewed string `json:"renewTime"`
}

type kubeLease struct {
	APIVersion string               `json:"apiVersion"`
	Kind       string               `json:"kind"`
	Metadata   kubePlatformMetadata `json:"metadata"`
	Spec       kubeLeaseSpec        `json:"spec"`
}

// NewKubernetesAuthority 业务作用：冻结基于实际 Kubernetes Lease 的部署控制权，建立唯一进程持有者身份。
// 参数说明：
// - options：原部署、明确 API 和命名空间、TLS 客户端、可选 ServiceAccount 回调及正预算。
// 返回：准备好的原权威。缺省 30 秒调和、3 秒请求、120 秒租约，构造不获取租约或读取材料。
func NewKubernetesAuthority(options KubernetesOptions) (*KubernetesAuthority, error) {
	if options.ReconcileInterval == 0 {
		options.ReconcileInterval = 30 * time.Second
	}
	if options.RequestTimeout == 0 {
		options.RequestTimeout = 3 * time.Second
	}
	if options.LeaseDuration == 0 {
		options.LeaseDuration = 120 * time.Second
	}
	if options.Scope == nil || options.Scope.state == nil || options.Client == nil ||
		!validControlEndpoint(options.Endpoint, options.Scope.state.environment == "local") ||
		!validDNSLabel(options.Namespace) || options.Namespace != strings.ToLower(options.Namespace) ||
		!validMilliseconds(options.ReconcileInterval, 5*time.Second, 300*time.Second) ||
		!validMilliseconds(options.RequestTimeout, 100*time.Millisecond, 30*time.Second) {
		return nil, ErrInvalid
	}
	if !validMilliseconds(options.LeaseDuration, max(3*options.ReconcileInterval, 2*options.RequestTimeout), time.Hour) {
		return nil, ErrInvalid
	}
	return &KubernetesAuthority{state: &kubernetesAuthorityState{
		scope:     options.Scope.state,
		client:    options.Client,
		endpoint:  strings.TrimRight(options.Endpoint, "/"),
		namespace: options.Namespace,
		token:     options.Token,
		timeout:   options.RequestTimeout,
		seconds:   int64((options.LeaseDuration + time.Second - 1) / time.Second),
		holder:    rand.Text(),
		slot:      make(chan struct{}, 1),
	}}, nil
}

// Acquire 业务作用：使用资源版本 CAS 获取或续约原部署 Lease，保留其它仍有效的持有者。
// 参数说明：
// - ctx：整个读取、创建或续约及回执预算。
// 返回：回读证实由本实例持有且留有请求预算时成功。争用、未知归属或不完整证据不允许平台写入。
func (a *KubernetesAuthority) Acquire(ctx context.Context) error {
	if a == nil || a.state == nil || ctx == nil {
		return ErrInvalid
	}
	s := a.state
	return s.serial(ctx, func() error {
		// 重新取得权威的回执尚未确认前，旧轮次不能为新的外部写入提供资格。
		s.leaseUID = ""
		name, collection := s.scope.ownerID("leader"), s.leaseCollection()
		current, err := s.getLease(ctx)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		desired := kubeLease{
			APIVersion: "coordination.k8s.io/v1",
			Kind:       "Lease",
			Metadata: kubePlatformMetadata{
				Name:      name,
				Namespace: s.namespace,
				Labels:    map[string]string{platformOwnerLabel: s.scope.ownerID("owner")},
			},
			Spec: kubeLeaseSpec{
				Holder:  s.holder,
				Seconds: s.seconds,
				Renewed: now.Format(kubeMicroTime),
			},
		}
		method, path := http.MethodPost, collection
		if current != nil {
			expires, valid := current.expiration()
			if !valid {
				return ErrAuthorityLost
			}
			// 同一 owner 的第二副本只在旧持有者确实到期后尝试 CAS，不能擅自覆盖活动租约。
			if current.Spec.Holder != s.holder && expires.After(now) {
				return ErrAuthorityHeld
			}
			method, path = http.MethodPut, collection+"/"+name
			desired.Metadata.UID = current.Metadata.UID
			desired.Metadata.ResourceVersion = current.Metadata.ResourceVersion
		}
		body, err := s.request(ctx, method, path, desired)
		if errors.Is(err, ErrResourceConflict) {
			return errors.Join(ErrAuthorityHeld, err)
		}
		if err != nil {
			return err
		}
		confirmed, err := s.decodeLease(body)
		if err != nil {
			return err
		}
		expires, valid := confirmed.expiration()
		if !valid || confirmed.Spec.Holder != s.holder || !expires.After(time.Now().Add(s.timeout)) ||
			current != nil && confirmed.Metadata.UID != current.Metadata.UID {
			// 只有服务端真实 CAS 回执代表取得新权威，未知回执不得进入平台写入。
			return ErrAuthorityLost
		}
		s.leaseUID = confirmed.Metadata.UID
		return nil
	})
}

const kubeMicroTime = "2006-01-02T15:04:05.000000Z"

// guard 业务作用：在每次外部动作前从当前 API 重读取 Lease，期限覆盖真实的动作预算。
// 参数说明：
// - ctx：当前调用预算。
// - action：持有相同原权威时可执行的一次副作用。
// 返回：重复确认同一实例、有效剩余期后执行动作；失权、过期或证据消失立即拒绝。
func (a *KubernetesAuthority) guard(ctx context.Context, action func(context.Context) error) error {
	if a == nil || a.state == nil || ctx == nil || action == nil {
		return ErrInvalid
	}
	s := a.state
	return s.serial(ctx, func() error {
		if s.leaseUID == "" {
			return ErrAuthorityLost
		}
		lease, err := s.getLease(ctx)
		if err != nil {
			return errors.Join(ErrAuthorityLost, err)
		}
		if lease == nil {
			return ErrAuthorityLost
		}
		expires, valid := lease.expiration()
		deadline := time.Now().Add(s.timeout)
		if !valid || lease.Metadata.UID != s.leaseUID || lease.Spec.Holder != s.holder || !expires.After(deadline) {
			// 活动请求的最迟时刻必须落在已证实的剩余权威内，边界等于到期也须拒绝。
			return ErrAuthorityLost
		}
		bounded, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		if err := bounded.Err(); err != nil {
			return err
		}
		return action(bounded)
	})
}

// getLease 业务作用：从固定授权命名空间取得原部署当前 Lease 的实际回执。
// 参数说明：
// - ctx：本次读取的总预算。
// 返回：具有完整归属和物理版本的原 Lease，缺席交付空，错误不替换为其它范围。
func (s *kubernetesAuthorityState) getLease(ctx context.Context) (*kubeLease, error) {
	data, err := s.request(ctx, http.MethodGet, s.leaseCollection()+"/"+s.scope.ownerID("leader"), nil)
	if err != nil || data == nil {
		return nil, err
	}
	return s.decodeLease(data)
}

// leaseCollection 业务作用：只在固定的 Kubernetes 授权命名空间内定位 Lease 资源。
// 参数说明: 无。
// 返回：内部生成的精确 API 资源路径。
func (s *kubernetesAuthorityState) leaseCollection() string {
	return "/apis/coordination.k8s.io/v1/namespaces/" + s.namespace + "/leases"
}

// decodeLease 业务作用：从 API 实际 JSON 校验原资源类型、名字、命名空间和不可替代的版本与归属标签。
// 参数说明：
// - data：本次收到的有限原正文。
// 返回：有证据的 Lease；任何字段缺失或归属不符拒绝后续动作。
func (s *kubernetesAuthorityState) decodeLease(data []byte) (*kubeLease, error) {
	var lease kubeLease
	if err := json.Unmarshal(data, &lease); err != nil || lease.Kind != "Lease" || lease.APIVersion != "coordination.k8s.io/v1" ||
		!s.validMetadata(lease.Metadata, s.scope.ownerID("leader")) {
		return nil, ErrKubernetesResponse
	}
	if lease.Metadata.Labels[platformOwnerLabel] != s.scope.ownerID("owner") {
		return nil, ErrResourceOwner
	}
	return &lease, nil
}

// validMetadata 业务作用：检查 API 回执确实指向原命名空间内的具体唯一资源。
// 参数说明：
// - metadata：实际回复的对象元数据。
// - name：当前部署期待的固定资源名。
// 返回：回执包含匹配身份、UID 与 CAS 版本时成功。
func (s *kubernetesAuthorityState) validMetadata(metadata kubePlatformMetadata, name string) bool {
	return metadata.Name == name && metadata.Namespace == s.namespace && metadata.UID != "" && metadata.ResourceVersion != ""
}

// expiration 业务作用：根据 Kubernetes 原续约时间和秒级有效期取得可用于动作预算的准确边界。
// 参数说明: 无。
// 返回：真实到期值；无法解析、超出范围或缺少持有者时拒绝使用。
func (l *kubeLease) expiration() (time.Time, bool) {
	renewed, err := time.Parse(time.RFC3339Nano, l.Spec.Renewed)
	if err != nil || l.Spec.Seconds < 1 || l.Spec.Seconds > 3600 || l.Spec.Holder == "" {
		return time.Time{}, false
	}
	return renewed.Add(time.Duration(l.Spec.Seconds) * time.Second), true
}

// serial 业务作用：只允许一个当前控制动作持有该实例的权威续约或外部使用权。
// 参数说明：
// - ctx：等待资格与实际调用的原预算。
// - operation：需要保持同一实例权威的实际动作。
// 返回：已关闭或等待取消时拒绝，并发提交不能跨过本次实际结束。
func (s *kubernetesAuthorityState) serial(ctx context.Context, operation func() error) error {
	if s.closed.Load() {
		return ErrAuthorityLost
	}
	select {
	case s.slot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() {
		<-s.slot
	}()
	if s.closed.Load() {
		return ErrAuthorityLost
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return operation()
}

// Close 业务作用：停止本实例的续约及新增控制动作并等待实际在途活动退出。
// 参数说明: 无。
// 返回：本地权威已停止。原 Lease 自己到期，避免关闭时删除可能已经交接的资源。
func (a *KubernetesAuthority) Close() error {
	if a == nil || a.state == nil {
		return ErrInvalid
	}
	s := a.state
	s.closed.Store(true)
	s.slot <- struct{}{}
	<-s.slot
	return nil
}

// scope 业务作用：固定本实例控制权对应的不可变部署范围。
// 参数说明: 无。
// 返回：原范围，非法实例交付空。
func (a *KubernetesAuthority) scope() *scopeState {
	if a == nil || a.state == nil {
		return nil
	}
	return a.state.scope
}

// freeze 业务作用：保留同一实例 Lease 权威供独立平台调和器使用。
// 参数说明: 无。
// 返回：共享原生命周期的独立权威句柄。
func (a *KubernetesAuthority) freeze() Authority {
	frozen := *a
	return &frozen
}

// String 业务作用：隐藏平台权威的端点、凭据及实际 Lease 持有者信息。
// 参数说明: 无。
// 返回：固定安全类型名称。
func (a KubernetesAuthority) String() string {
	return "nametrics_platform.KubernetesAuthority"
}

// GoString 业务作用：用于稳定的详细类型诊断。
// 参数说明: 无。
// 返回：不含私有信息的类型名称。
func (a KubernetesAuthority) GoString() string {
	return a.String()
}

// LogValue 业务作用：结构化诊断只输出已固定的控制面类型。
// 参数说明: 无。
// 返回：安全类型记录。
func (a KubernetesAuthority) LogValue() slog.Value {
	return slog.StringValue(a.String())
}
