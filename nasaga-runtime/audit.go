package nasaga_runtime

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"

	"nasa/nabudget"
)

var (
	ErrAuditRequest = errors.New("nasaga: invalid audit request")
	ErrAuditPage    = errors.New("nasaga: unconfirmed audit page")
)

// AuditRequest 指定审计目标与单页容量；PageSize 为 0 使用服务端默认 100。
type AuditRequest struct {
	TenantID  string
	SagaID    string
	PageSize  int
	PageToken string
}

// AuditMetadata 描述审计事实的公共投影；时间文本保留数据库表示，不重算毫秒或推断时序。
type AuditMetadata struct {
	AuditID          string
	Kind             string
	StateVersion     Optional[uint64]
	Actor            Optional[string]
	Reason           Optional[string]
	OccurredAt       string
	OccurredAtMillis int64
}

// AuditRecord 保存完整公共元数据与只读 JSON 明细；明细不授予执行或恢复权。
type AuditRecord struct {
	metadata AuditMetadata
	details  []byte
}

// AuditPage 保存单一实例的一页审计记录，下一页资格由协调服务签发。
type AuditPage struct {
	records []AuditRecord
	next    string
}

// Audit 业务作用：通过固定实例路径读取有界审计页，保留 GET 正文与签名的一致性。
// 参数说明：
// - budget：全部分页调用共用的请求总预算。
// - request：租户、实例及可选页大小/token；页大小为 0 且 token 为空时发送空正文。
// - traceparent：可选合法 W3C v00 上下文。
// 返回：完整有界页面；非法请求不发送，损坏、超页或无效继续资格拒绝整页。
func (c *HTTPClient) Audit(budget *nabudget.RequestBudget, request AuditRequest, traceparent string) (AuditPage, error) {
	if c == nil || c.transport == nil || !validOpaque(request.TenantID, 256) || !validOpaque(request.SagaID, 256) ||
		request.PageSize < 0 || request.PageSize > 1000 || request.PageToken != "" && !validOpaque(request.PageToken, 4161) {
		return AuditPage{}, httpLocalFailure(ErrAuditRequest)
	}
	permit, err := c.beginCall(budget)
	if err != nil {
		return AuditPage{}, err
	}
	defer permit.Release()
	var body []byte
	if request.PageSize != 0 || request.PageToken != "" {
		fields := make(map[string]any, 2)
		if request.PageSize != 0 {
			fields["page_size"] = request.PageSize
		}
		if request.PageToken != "" {
			fields["page_token"] = request.PageToken
		}
		body, _ = json.Marshal(fields)
	}
	maximum := request.PageSize
	if maximum == 0 {
		maximum = 100
	}
	// 分页条件属于原始 GET 正文，不能改到未被协议签名覆盖的 query string。
	route := "/instances/" + url.PathEscape(request.TenantID) + "/" + url.PathEscape(request.SagaID) + "/audit"
	response, err := c.transport.Exchange(budget, http.MethodGet, route, body, traceparent)
	if err != nil {
		return AuditPage{}, err
	}
	if !jsonResponse(response) || !validJSONDocument(response.body) {
		return AuditPage{}, httpUnknownFailure(response.status, ErrAuditPage)
	}
	page, err := decodeAuditPage(response.body, maximum, request.PageToken)
	if err != nil {
		return AuditPage{}, httpUnknownFailure(response.status, ErrAuditPage)
	}
	if err := budget.Check(); err != nil {
		return AuditPage{}, httpUnknownFailure(response.status, err)
	}
	return page, nil
}

// decodeAuditPage 业务作用：在记录发布前核对页面规模、事实唯一性和下一页资格。
// 参数说明：
// - encoded：经过完整 JSON 校验的有界响应。
// - maximum：本次有效页大小。
// - previousToken：本次使用的原始 token，下一页不得原样循环返回。
// 返回：全部记录合法时返回页面；任一损坏拒绝整页，不泄漏部分审计事实。
func decodeAuditPage(encoded []byte, maximum int, previousToken string) (AuditPage, error) {
	fields, err := protocolObject(encoded, []string{"records", "next_page_token"})
	if err != nil || len(fields) != 2 {
		return AuditPage{}, ErrAuditPage
	}
	rows, err := protocolArray(fields["records"], maximum)
	if err != nil {
		return AuditPage{}, ErrAuditPage
	}
	next, err := pageToken(fields["next_page_token"])
	if err != nil || next != "" && (len(rows) == 0 || next == previousToken) {
		return AuditPage{}, ErrAuditPage
	}
	page := AuditPage{
		records: make([]AuditRecord, 0, len(rows)),
		next:    next,
	}
	seen := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		record, err := decodeAuditRecord(row)
		if err != nil {
			return AuditPage{}, ErrAuditPage
		}
		if _, duplicate := seen[record.metadata.AuditID]; duplicate {
			return AuditPage{}, ErrAuditPage
		}
		seen[record.metadata.AuditID] = struct{}{}
		page.records = append(page.records, record)
	}
	return page, nil
}

// decodeAuditRecord 业务作用：校验审计公共字段并保留明细原文，不将观察记录转换为动作资格。
// 参数说明：
// - encoded：已校验 JSON 的单条事实投影。
// 返回：有效身份、已知 kind、时间和对象明细；未知字段、缺失证据或重复明细字段拒绝。
func decodeAuditRecord(encoded []byte) (AuditRecord, error) {
	fields, err := protocolObject(encoded, []string{
		"audit_id", "kind", "state_version", "actor", "reason", "occurred_at", "occurred_at_ms", "details",
	})
	if err != nil {
		return AuditRecord{}, ErrAuditPage
	}
	var result AuditRecord
	result.metadata.AuditID, err = protocolString(fields["audit_id"])
	if err != nil || !validOpaque(result.metadata.AuditID, 512) {
		return AuditRecord{}, ErrAuditPage
	}
	result.metadata.Kind, err = protocolString(fields["kind"])
	if err != nil {
		return AuditRecord{}, ErrAuditPage
	}
	switch result.metadata.Kind {
	case "attempt", "transition", "control", "management", "conflict":
	default:
		return AuditRecord{}, ErrAuditPage
	}
	result.metadata.OccurredAt, err = protocolString(fields["occurred_at"])
	if err != nil || !validOpaque(result.metadata.OccurredAt, 256) {
		return AuditRecord{}, ErrAuditPage
	}
	instant, err := optionalMillis(fields["occurred_at_ms"])
	if err != nil || !instant.Present {
		return AuditRecord{}, ErrAuditPage
	}
	result.metadata.OccurredAtMillis = instant.Value
	if raw, exists := fields["state_version"]; exists {
		value, err := protocolUint(raw, 64)
		if err != nil {
			return AuditRecord{}, ErrAuditPage
		}
		result.metadata.StateVersion = Optional[uint64]{
			Value:   value,
			Present: true,
		}
	}
	// 状态/控制迁移必须携带序列证据；其它事实不以默认零值伪装成已知迁移序号。
	if (result.metadata.Kind == "transition" || result.metadata.Kind == "control") && !result.metadata.StateVersion.Present {
		return AuditRecord{}, ErrAuditPage
	}
	result.metadata.Actor, err = optionalString(fields["actor"])
	if err != nil {
		return AuditRecord{}, ErrAuditPage
	}
	result.metadata.Reason, err = optionalString(fields["reason"])
	if err != nil {
		return AuditRecord{}, ErrAuditPage
	}
	// 明细是只读投影而非可执行命令；只核对对象与顶层字段唯一性，内部业务值不重新解释或编码。
	if _, err := protocolObject(fields["details"], nil); err != nil {
		return AuditRecord{}, ErrAuditPage
	}
	result.details = bytes.Clone(fields["details"])
	return result, nil
}

// Metadata 业务作用：提供不含可变引用的审计公共事实。
// 参数说明: 无。
// 返回：独立值副本，保留缺失版本与零版本的区别。
func (r AuditRecord) Metadata() AuditMetadata {
	return r.metadata
}

// Details 业务作用：交付审计明细的原始 JSON 副本，供只读展示或专门业务解析。
// 参数说明: 无。
// 返回：独立对象原文；不推断内部字段的动作授权、状态推进或恢复资格。
func (r AuditRecord) Details() json.RawMessage {
	return bytes.Clone(r.details)
}

// String 业务作用：记录审计类型时隐藏身份、管理原因与业务明细。
// 参数说明: 无。
// 返回：仅含已知 kind 的脱敏摘要。
func (r AuditRecord) String() string {
	return "nasaga.AuditRecord{kind:" + r.metadata.Kind + "}"
}

// GoString 业务作用：防止详细格式化展开审计原文。
// 参数说明: 无。
// 返回：与 String 相同的脱敏摘要。
func (r AuditRecord) GoString() string {
	return r.String()
}

// Records 业务作用：提供独立的审计记录集合，每条记录仍保持原文不可变。
// 参数说明: 无。
// 返回：记录切片副本，不暴露内部 details 切片。
func (p AuditPage) Records() []AuditRecord {
	return slices.Clone(p.records)
}

// NextPageToken 业务作用：保留后续审计页的原始资格，不在客户端重建数据库游标。
// 参数说明: 无。
// 返回：有界不透明 token；空字符串表示末页。
func (p AuditPage) NextPageToken() string {
	return p.next
}

// String 业务作用：观察审计页容量时隐藏记录内容和分页 token。
// 参数说明: 无。
// 返回：仅有记录数的脱敏文本。
func (p AuditPage) String() string {
	return fmt.Sprintf("nasaga.AuditPage{records:%d}", len(p.records))
}

// GoString 业务作用：阻止详细格式化展开审计集合。
// 参数说明: 无。
// 返回：与 String 相同的脱敏文本。
func (p AuditPage) GoString() string {
	return p.String()
}
