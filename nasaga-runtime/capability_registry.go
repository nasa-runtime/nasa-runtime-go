package nasaga_runtime

import (
	"errors"
	"net/http"
	"time"

	"nasa/nabudget"
)

const maxCapabilityLeaseMillis = 120_000

var ErrCapabilityReceipt = errors.New("nasaga: unconfirmed capability lease receipt")

// CapabilityLease 保存已确认的服务端租约及收窄后的本地单调执行期限。
type CapabilityLease struct {
	AcceptedUntilMillis int64
	Digest              string
	RouteGeneration     uint64
	CatalogGeneration   uint64
	descriptor          HTTPCapability
	readyUntil          time.Time
}

// Descriptor 业务作用：为原副本续租提供已经与持久收据匹配的能力描述。
// 参数说明: 无。
// 返回：同一声明及已确认的路由代次；零值租约返回空能力。
func (l CapabilityLease) Descriptor() HTTPCapability {
	return l.descriptor
}

// ReadyUntil 业务作用：提供参与端本地可保守使用的执行准入截止时间。
// 参数说明: 无。
// 返回：携带单调时钟的截止点；零值没有任何准入期限。
func (l CapabilityLease) ReadyUntil() time.Time {
	return l.readyUntil
}

// RegisterCapability 业务作用：在固定协调服务登记或续租原副本及步骤的 HTTP 能力。
// 参数说明：
// - budget：登记的签名、传输和完整收据验证使用的总预算。
// - capability：与当前认证拥有者对应的冻结能力描述；续租可使用上一回执的 Descriptor。
// - traceparent：可选合法 W3C 链路上下文。
// 返回：与原能力摘要匹配且仍在有效期内的持久收据。无充分权威证据时不得开放执行。
func (c *HTTPClient) RegisterCapability(budget *nabudget.RequestBudget, capability HTTPCapability, traceparent string) (CapabilityLease, error) {
	if c == nil || c.transport == nil || capability.document.RouteGeneration == 0 ||
		capability.document.Owner != c.transport.signer.producer {
		// 发布者只能为已冻结步骤的同一 owner 登记，错配不能向共享目录发送。
		return CapabilityLease{}, httpLocalFailure(ErrCapability)
	}
	started := time.Now()
	permit, err := c.beginCall(budget)
	if err != nil {
		return CapabilityLease{}, err
	}
	defer permit.Release()
	body, err := capability.MarshalJSON()
	if err != nil {
		return CapabilityLease{}, httpLocalFailure(ErrCapability)
	}
	response, err := c.transport.Exchange(budget, http.MethodPost, "/registry/capabilities", body, traceparent)
	if err != nil {
		return CapabilityLease{}, err
	}
	lease, err := decodeCapabilityLease(response, capability, started)
	if err != nil {
		return CapabilityLease{}, httpUnknownFailure(response.status, err)
	}
	if err := budget.Check(); err != nil {
		return CapabilityLease{}, httpUnknownFailure(response.status, err)
	}
	return lease, nil
}

// decodeCapabilityLease 业务作用：复验持久路由代次、内容摘要和未过期的本地执行期限。
// 参数说明：
// - response：完整有界的协调服务 HTTP 响应。
// - capability：本次发送的完整原能力。
// - started：发起时的本地单调时点。
// 返回：签收的原能力续租材料；响应损坏、归因错配或期限已经消耗时拒绝。
func decodeCapabilityLease(response HTTPResponse, capability HTTPCapability, started time.Time) (CapabilityLease, error) {
	if !jsonResponse(response) || !validJSONDocument(response.body) {
		return CapabilityLease{}, ErrCapabilityReceipt
	}
	fields, err := protocolObject(response.body, []string{
		"accepted_until_ms",
		"capability_digest",
		"route_generation",
		"catalog_generation",
	})
	if err != nil {
		return CapabilityLease{}, ErrCapabilityReceipt
	}
	expiry, expiryErr := optionalMillis(fields["accepted_until_ms"])
	digest, digestErr := protocolString(fields["capability_digest"])
	route, routeErr := protocolUint(fields["route_generation"], 64)
	catalog, catalogErr := protocolUint(fields["catalog_generation"], 64)
	if errors.Join(expiryErr, digestErr, routeErr, catalogErr) != nil || !expiry.Present || !lowerHex(digest, 64) ||
		route < capability.document.RouteGeneration || catalog == 0 {
		return CapabilityLease{}, ErrCapabilityReceipt
	}
	// Catalog 在持久行锁内分配代次。将其绑定到本次声明后再重算摘要，拒绝同名异路由的收据。
	capability.document.RouteGeneration = route
	expected, err := capability.capabilityDigest()
	if err != nil || digest != expected {
		return CapabilityLease{}, ErrCapabilityReceipt
	}
	now := time.Now()
	if expiry.Value <= now.UnixMilli() || now.UnixMilli() < 0 {
		return CapabilityLease{}, ErrCapabilityReceipt
	}
	leaseMillis := min(capability.document.RequestedLeaseMillis, maxCapabilityLeaseMillis)
	remainingMillis := min(uint64(expiry.Value-now.UnixMilli()), leaseMillis)
	deadline := now.Add(time.Duration(remainingMillis) * time.Millisecond)
	localLimit := started.Add(time.Duration(leaseMillis) * time.Millisecond)
	if localLimit.Before(deadline) {
		deadline = localLimit
	}
	// 响应等待已消耗本地租期，任何迟到收据都不能重新开放执行资格。
	if !deadline.After(now) {
		return CapabilityLease{}, ErrCapabilityReceipt
	}
	return CapabilityLease{
		AcceptedUntilMillis: expiry.Value,
		Digest:              digest,
		RouteGeneration:     route,
		CatalogGeneration:   catalog,
		descriptor:          capability,
		readyUntil:          deadline,
	}, nil
}
