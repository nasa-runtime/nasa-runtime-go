package nanacos

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"

	"nasa/nabase/httpclient"
)

const ownerMetadata = "nasa.discovery.owner"

var (
	ErrRegistrationConflict   = errors.New("nanacos: registration endpoint or ownership conflicts")
	ErrRegistrationIneligible = errors.New("nanacos: registration is disabled")
	ErrRegistrationUnknown    = errors.New("nanacos: registration publication result is unknown")
)

// RegistrationEvidence 是对同一自有实例取得的管理状态。
type RegistrationEvidence string

const (
	RegistrationMissing   RegistrationEvidence = "missing"
	RegistrationUnhealthy RegistrationEvidence = "unhealthy"
	RegistrationDisabled  RegistrationEvidence = "disabled"
	RegistrationHealthy   RegistrationEvidence = "healthy"
)

// OwnedRegistrationOptions 将服务、具体实例与持久性冻结为一个受管注册。
type OwnedRegistrationOptions struct {
	Service     string
	Instance    Registration
	Persistent  bool
	ExactWeight bool // 为 true 时保留显式声明的零权重。
}

// OwnedRegistration 固定命名权威、实例身份与一次运行期的随机归属。
// 它的副本共享同一操作顺序，应用负责何时调用及停止。
type OwnedRegistration struct {
	state *ownedRegistrationState
}

// RegistrationKey 可比较同一 Nacos 权威内的物理写入身份。
// 集群和持久性不参与写入身份，不能用它们划分重叠端点。
type RegistrationKey struct {
	endpoint  string
	namespace string
	group     string
	service   string
	address   netip.AddrPort
}

type publicationState uint8

const (
	publicationPending publicationState = iota
	publicationUnknown
	publicationAcknowledged
)

type ownedRegistrationState struct {
	client       *Client
	service      string
	address      netip.AddrPort
	persistent   bool
	owner        string
	registration url.Values
	gate         chan struct{}
	publication  publicationState
}

// NewOwnedRegistration 业务作用：固定写入身份并为本次控制域分配保留的 owner 元数据。
// 参数说明：
// - options：该固定客户端内的服务、实例属性及是否持久。
// 返回：经本地验证的注册句柄。无远端副作用，调用方不能覆写保留的所有权标记。
func (c *Client) NewOwnedRegistration(options OwnedRegistrationOptions) (*OwnedRegistration, error) {
	instance := options.Instance
	if _, exists := instance.Metadata[ownerMetadata]; exists {
		return nil, ErrInstance
	}
	owner := rand.Text()
	instance.Metadata = make(map[string]string, len(options.Instance.Metadata)+1)
	maps.Copy(instance.Metadata, options.Instance.Metadata)
	instance.Metadata[ownerMetadata] = owner
	form, err := c.registrationValues(options.Service, instance)
	if err != nil {
		return nil, err
	}
	if options.ExactWeight && instance.Weight == 0 {
		form.Set("weight", "0")
	}
	form.Set("ephemeral", strconv.FormatBool(!options.Persistent))
	return &OwnedRegistration{
		state: &ownedRegistrationState{
			client:       c,
			service:      options.Service,
			address:      netip.AddrPortFrom(instance.Address.Addr().Unmap(), instance.Address.Port()),
			persistent:   options.Persistent,
			owner:        owner,
			registration: form,
			gate:         make(chan struct{}, 1),
		},
	}, nil
}

// Key 业务作用：让宿主在启动前拒绝同一物理写入范围内的重复注册。
// 参数说明: 无。
// 返回：可用于相等比较的只读键。空句柄交付零值。
func (r *OwnedRegistration) Key() RegistrationKey {
	if r == nil || r.state == nil {
		return RegistrationKey{}
	}
	s := r.state
	return RegistrationKey{
		endpoint:  s.client.sourceKey,
		namespace: s.client.namespace,
		group:     s.client.group,
		service:   s.service,
		address:   s.address,
	}
}

// Register 业务作用：确认所有集群中原端点空缺，再在实际写入移交处复验本地资格。
// 参数说明：
// - ctx：确权、发布与清理共享的调用取消及期限。
// - admit：在宿主权威保护范围内同步移交一次发送的回调。
// 返回：收到注册确认时成功。已有实例或证据不明时不发出注册，未知回执需沿原句柄回查或摘流。
func (r *OwnedRegistration) Register(ctx context.Context, admit httpclient.ExternalAdmission) error {
	if admit == nil {
		return ErrRequest
	}
	s, budget, end, err := r.begin(ctx)
	if err != nil {
		return err
	}
	defer end()
	switch s.publication {
	case publicationUnknown:
		// 应答丢失的首次写入可能迟到，原句柄不得重新提交同一个注册身份。
		return ErrRegistrationUnknown
	case publicationAcknowledged:
		// 本地已确认的写入可能尚未传播到管理列表，不能以暂时空缺覆盖原实例。
		return ErrRegistrationConflict
	}
	row, err := s.ownedInstance(budget)
	if err != nil {
		return err
	}
	if row != nil {
		// 重放会覆盖管理端属性，即使已由本 owner 写入也不能再次注册。
		return ErrRegistrationConflict
	}
	if err := s.ensureVacant(budget); err != nil {
		return err
	}
	// 取证后本地资格仍可能变化，只有实际移交成功才承担未知写入责任。
	err = s.client.mutate(budget, http.MethodPost, s.registration, func(ctx context.Context, submit func() error) error {
		return admit(ctx, func() error {
			if err := submit(); err != nil {
				return err
			}
			s.publication = publicationUnknown
			return nil
		})
	})
	switch {
	case err == nil:
		s.publication = publicationAcknowledged
	case errors.Is(err, ErrAuthentication):
		// 服务端明确拒绝此次写入，可在权限恢复后重新检查是否具备首发资格。
		s.publication = publicationPending
	case s.publication == publicationUnknown:
		return errors.Join(ErrRegistrationUnknown, err)
	}
	return err
}

// Renew 业务作用：在管理端确认自有实例仍获准服务时续约原临时实例，不覆盖其管理属性。
// 参数说明：
// - ctx：确权及续约的共同期限。
// - admit：使用原运行期权威同步移交心跳，对持久实例无发送动作。
// 返回：确认原心跳或持久实例有效时成功。缺席、管理摘流、归属冲突均拒绝。
func (r *OwnedRegistration) Renew(ctx context.Context, admit httpclient.ExternalAdmission) error {
	if admit == nil {
		return ErrRequest
	}
	s, budget, end, err := r.begin(ctx)
	if err != nil {
		return err
	}
	defer end()
	row, err := s.ownedInstance(budget)
	if err != nil {
		return err
	}
	if row == nil {
		// 已证实缺席只否定原租约；续约没有创建新实例的权力。
		return ErrInstanceMissing
	}
	if !*row.Enabled || *row.Weight <= 0 {
		// 运维摘流和零权重都应持续生效，不能以本地健康作为续约授权。
		return ErrRegistrationIneligible
	}
	if s.persistent {
		return nil
	}
	return s.client.RenewAdmitted(budget, s.service, s.address, admit)
}

// Inspect 业务作用：按原命名身份、持久性和所有权交付管理证据，供应用维护就绪。
// 参数说明：
// - ctx：读取本次管理证据的原取消与期限。
// 返回：明确缺席、已禁用、不健康或健康。身份冲突与无法获得完整证据以错误返回。
func (r *OwnedRegistration) Inspect(ctx context.Context) (RegistrationEvidence, error) {
	s, budget, end, err := r.begin(ctx)
	if err != nil {
		return "", err
	}
	defer end()
	row, err := s.ownedInstance(budget)
	switch {
	case err != nil:
		return "", err
	case row == nil:
		return RegistrationMissing, nil
	case !*row.Enabled || *row.Weight <= 0:
		return RegistrationDisabled, nil
	case *row.Healthy:
		return RegistrationHealthy, nil
	default:
		return RegistrationUnhealthy, nil
	}
}

// Deregister 业务作用：核验当前归属后摘除精确实例，允许确认首发结果丢失后的原注册。
// 参数说明：
// - ctx：原运行期退出或本地摘流的独立期限。
// 返回：原实例明确缺席或删除成功时返回 nil。服务端删除不提供跨进程原子所有权比较。
func (r *OwnedRegistration) Deregister(ctx context.Context) error {
	s, budget, end, err := r.begin(ctx)
	if err != nil {
		return err
	}
	defer end()
	row, err := s.ownedInstance(budget)
	if err != nil || row == nil {
		// 缺证或已有其它 owner 时，不能执行服务端无条件删除。
		return err
	}
	err = s.client.mutate(budget, http.MethodDelete, s.scope(), nil)
	if err == nil || errors.Is(err, ErrInstanceMissing) || errors.Is(err, ErrServiceMissing) {
		// 只有经原 owner 验证的明确删除能解除已确认首发的重放保护。未知首发仍可能晚于删除生效。
		if s.publication == publicationAcknowledged {
			s.publication = publicationPending
		}
		return nil
	}
	return err
}

// begin 业务作用：在同一注册所有者内串行确权与动作，使并发退出不会越过在途发布。
// 参数说明：
// - ctx：包括排队和真实传输在内的调用预算。
// 返回：原身份、有界上下文和唯一取用归还动作。期限耗尽不占有操作权。
func (r *OwnedRegistration) begin(ctx context.Context) (*ownedRegistrationState, context.Context, func(), error) {
	if r == nil || r.state == nil || ctx == nil {
		return nil, nil, nil, ErrConfig
	}
	s := r.state
	budget, cancel := context.WithTimeout(ctx, s.client.timeout)
	// 原写入可能仍在真实传输中，注销和重复首发必须等它完全交还操作权。
	select {
	case s.gate <- struct{}{}:
	case <-budget.Done():
		cancel()
		return nil, nil, nil, errors.Join(ErrRequest, budget.Err())
	}
	end := func() {
		cancel()
		<-s.gate
	}
	if err := budget.Err(); err != nil {
		end()
		return nil, nil, nil, errors.Join(ErrRequest, err)
	}
	return s, budget, end, nil
}

// scope 业务作用：复用已经校验的原实例身份，只传递管理查询及删除需要的字段。
// 参数说明: 无。
// 返回：独立的地址、集群和持久性参数，不携带可覆盖的注册属性。
func (s *ownedRegistrationState) scope() url.Values {
	values := s.client.scope(s.service)
	for _, key := range []string{"ip", "port", "ephemeral"} {
		values.Set(key, s.registration.Get(key))
	}
	return values
}

// ownedInstance 业务作用：从精确集群的管理端读取可证明当前归属的完整单条实例。
// 参数说明：
// - ctx：与当前维护动作共用的期限。
// 返回：明确缺席时为空；身份、持久性或 owner 不符时为冲突；不完整或未获准的证据返回错误。
func (s *ownedRegistrationState) ownedInstance(ctx context.Context) (*instanceResponse, error) {
	status, evidence, err := s.client.adminEvidence(ctx, adminInstancePath, s.scope())
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound && *evidence.Code == 20004 {
		return nil, nil
	}
	var row instanceResponse
	if status != http.StatusOK || *evidence.Code != 0 || json.Unmarshal(evidence.Data, &row) != nil {
		return nil, ErrResponse
	}
	address, err := adminAddress(row)
	if err != nil {
		return nil, err
	}
	if address != s.address || row.Cluster != s.client.cluster || *row.Ephemeral == s.persistent || row.Metadata[ownerMetadata] != s.owner {
		// 精确端点查询也可能返回另一记录，归属冲突不能作为续约、覆盖或删除许可。
		return nil, ErrRegistrationConflict
	}
	return &row, nil
}

// ensureVacant 业务作用：首次发布前从完整管理列表排查跨集群和持久性的同端点占用。
// 参数说明：
// - ctx：当前注册的剩余查询及发布预算。
// 返回：端点真实空缺时成功。权限缺失、列表不完整和不确定的服务缺席均阻止发布。
func (s *ownedRegistrationState) ensureVacant(ctx context.Context) error {
	values := s.client.scope(s.service)
	values.Del("clusterName")
	values.Set("healthyOnly", "false")
	status, evidence, err := s.client.adminEvidence(ctx, adminInstancePath+"/list", values)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound && *evidence.Code == 30000 {
		// 通用列表错误仍可能来自已有服务，只有详情专用缺席码可证明首次创建安全。
		values.Del("healthyOnly")
		status, evidence, err = s.client.adminEvidence(ctx, adminServicePath, values)
		if err != nil {
			return err
		}
		if status == http.StatusBadRequest && *evidence.Code == 21008 {
			return nil
		}
		return ErrResponse
	}
	var rows []instanceResponse
	if status != http.StatusOK || *evidence.Code != 0 || json.Unmarshal(evidence.Data, &rows) != nil || rows == nil {
		return ErrResponse
	}
	if len(rows) > s.client.registrationLimit {
		// 只有上限内的完整跨集群列表能证明首发端点空缺，超限时禁止提交。
		return ErrResponse
	}
	for _, row := range rows {
		address, err := adminAddress(row)
		if err != nil {
			return err
		}
		if address == s.address {
			// Nacos 写入身份跨 cluster，任何同端点记录都不能由这个 owner 接手。
			return ErrRegistrationConflict
		}
	}
	return nil
}
