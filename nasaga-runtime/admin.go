package nasaga_runtime

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"

	"nasa/nabudget"
)

var ErrAdminRequest = errors.New("nasaga: invalid management request")

// AdminAction 选择协调服务公开的固定管理动作。
type AdminAction string

const (
	AdminPause             AdminAction = "pause"
	AdminResume            AdminAction = "resume"
	AdminRetryCompensation AdminAction = "retry-compensation"
	AdminRetryResolution   AdminAction = "retry-resolution"
	AdminManualClose       AdminAction = "manual-close"
)

// AdminRequest 固定一个实例的管理身份、原因及两个独立的版本前置条件。
type AdminRequest struct {
	TenantID               string
	SagaID                 string
	OperationID            string
	Reason                 string
	ExpectedStateVersion   *uint64
	ExpectedControlVersion *uint64
}

type adminRequestBody struct {
	OperationID            string  `json:"operation_id"`
	Reason                 string  `json:"reason"`
	ExpectedStateVersion   *uint64 `json:"expected_state_version,omitempty"`
	ExpectedControlVersion *uint64 `json:"expected_control_version,omitempty"`
}

// Administer 业务作用：向协调服务提交一次受审计的实例管理动作，并验证返回的原实例快照。
// 参数说明：
// - budget：签名、网络传输和完整响应验证的总预算。
// - action：明确选择的固定协调管理动作。
// - request：租户、实例、稳定操作身份、审计原因和可选状态及控制版本。
// - traceparent：可选合法 W3C 链路上下文。
// 返回：仅交付同一租户和实例的完整已提交快照。无效输入在发送前被拒绝，无法确认的响应保留 Unknown。
func (c *HTTPClient) Administer(budget *nabudget.RequestBudget, action AdminAction, request AdminRequest, traceparent string) (Snapshot, error) {
	switch action {
	case AdminPause, AdminResume, AdminRetryCompensation, AdminRetryResolution, AdminManualClose:
	default:
		return Snapshot{}, httpLocalFailure(ErrAdminRequest)
	}
	if c == nil || c.transport == nil || !validOpaque(request.TenantID, 256) || !validOpaque(request.SagaID, 256) ||
		!validOpaque(request.OperationID, 190) || !validOpaque(request.Reason, 512) {
		return Snapshot{}, httpLocalFailure(ErrAdminRequest)
	}
	permit, err := c.beginCall(budget)
	if err != nil {
		return Snapshot{}, err
	}
	defer permit.Release()
	// 省略表示没有版本前置条件，显式零值仍须由服务端按原条件裁决。
	body, err := json.Marshal(adminRequestBody{
		OperationID:            request.OperationID,
		Reason:                 request.Reason,
		ExpectedStateVersion:   request.ExpectedStateVersion,
		ExpectedControlVersion: request.ExpectedControlVersion,
	})
	if err != nil {
		return Snapshot{}, httpLocalFailure(ErrAdminRequest)
	}
	// 动作来自封闭路由，租户和实例分别作为路径段编码，签名覆盖实际路径及最终正文。
	route := "/instances/" + url.PathEscape(request.TenantID) + "/" + url.PathEscape(request.SagaID) + "/" + string(action)
	response, err := c.transport.Exchange(budget, http.MethodPost, route, body, traceparent)
	if err != nil {
		return Snapshot{}, err
	}
	return acceptInstanceSnapshot(budget, response, request.TenantID, request.SagaID)
}
