package nasaga_runtime

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"nasa/nabudget"
)

var (
	ErrQueryRequest = errors.New("nasaga: invalid instance query")
	ErrQueryPage    = errors.New("nasaga: unconfirmed instance query page")
)

// QueryRequest 描述单页过滤范围；PageSize 为 0 使用 100，其它值限于 1..1000。
type QueryRequest struct {
	TenantID          string
	Workflow          string
	Statuses          []string
	CreatedFromMillis Optional[int64]
	CreatedToMillis   Optional[int64]
	AfterSagaID       string
	PageToken         string
	PageSize          int
}

// QueryPage 保留与冻结查询范围匹配的一页事实，不自动请求后续页面。
type QueryPage struct {
	sagas []Snapshot
	next  string
}

// Query 业务作用：读取一页指定租户的实例，交付前复验过滤范围、时间证据与分页容量。
// 参数说明：
// - budget：覆盖全部分页调用的总请求预算，后续页应复用而不是重新计时。
// - request：查询条件；调用期间不得并发改写 Statuses，冻结后不再读取调用方切片。
// - traceparent：可选合法 W3C v00 上下文。
// 返回：全部记录均符合过滤范围的独立页面；本地非法条件不发送，损坏或越界页面保持 Unknown。
func (c *HTTPClient) Query(budget *nabudget.RequestBudget, request QueryRequest, traceparent string) (QueryPage, error) {
	if c == nil || c.transport == nil {
		return QueryPage{}, httpLocalFailure(ErrQueryRequest)
	}
	permit, err := c.beginCall(budget)
	if err != nil {
		return QueryPage{}, err
	}
	defer permit.Release()
	query, encoded, err := freezeQuery(request)
	if err != nil {
		return QueryPage{}, httpLocalFailure(err)
	}
	response, err := c.transport.Exchange(budget, http.MethodPost, "/instances/query", encoded, traceparent)
	if err != nil {
		return QueryPage{}, err
	}
	if !jsonResponse(response) || !validJSONDocument(response.body) {
		return QueryPage{}, httpUnknownFailure(response.status, ErrQueryPage)
	}
	page, err := decodeQueryPage(response.body, query)
	if err != nil {
		return QueryPage{}, httpUnknownFailure(response.status, ErrQueryPage)
	}
	if err := budget.Check(); err != nil {
		return QueryPage{}, httpUnknownFailure(response.status, err)
	}
	return page, nil
}

// freezeQuery 业务作用：冻结有界过滤条件并产生单一 HTTP 原文，避免发送与响应核对使用不同条件。
// 参数说明：
// - request：尚未冻结的单页请求。
// 返回：复制、排序去重后的条件与 wire 正文；不支持的状态、时间或游标组合拒绝。
func freezeQuery(request QueryRequest) (QueryRequest, []byte, error) {
	if !validOpaque(request.TenantID, 256) || request.Workflow != "" && !validStructured(request.Workflow) ||
		len(request.Statuses) > 8 || request.AfterSagaID != "" && !validOpaque(request.AfterSagaID, 256) ||
		request.PageToken != "" && !validOpaque(request.PageToken, 4161) || request.PageSize < 0 || request.PageSize > 1000 {
		return QueryRequest{}, nil, ErrQueryRequest
	}
	for _, value := range []Optional[int64]{request.CreatedFromMillis, request.CreatedToMillis} {
		if value.Present && (value.Value < 0 || value.Value > 32_536_771_199_999) {
			return QueryRequest{}, nil, ErrQueryRequest
		}
	}
	if request.CreatedFromMillis.Present && request.CreatedToMillis.Present && request.CreatedFromMillis.Value > request.CreatedToMillis.Value ||
		request.AfterSagaID != "" && (request.PageToken != "" || request.CreatedFromMillis.Present || request.CreatedToMillis.Present) {
		return QueryRequest{}, nil, ErrQueryRequest
	}
	request.Statuses = slices.Clone(request.Statuses)
	for _, status := range request.Statuses {
		if !validSagaStatus(status) {
			return QueryRequest{}, nil, ErrQueryRequest
		}
	}
	slices.Sort(request.Statuses)
	request.Statuses = slices.Compact(request.Statuses)
	if request.PageSize == 0 {
		request.PageSize = 100
	}
	fields := map[string]any{
		"tenant_id": request.TenantID,
		"page_size": request.PageSize,
	}
	if request.Workflow != "" {
		fields["workflow"] = request.Workflow
	}
	if len(request.Statuses) != 0 {
		fields["statuses"] = request.Statuses
	}
	if request.CreatedFromMillis.Present {
		fields["created_from_ms"] = request.CreatedFromMillis.Value
	}
	if request.CreatedToMillis.Present {
		fields["created_to_ms"] = request.CreatedToMillis.Value
	}
	if request.AfterSagaID != "" {
		fields["after_saga_id"] = request.AfterSagaID
	}
	if request.PageToken != "" {
		fields["page_token"] = request.PageToken
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return QueryRequest{}, nil, ErrQueryRequest
	}
	return request, encoded, nil
}

// decodeQueryPage 业务作用：把页面中每条事实限制在同一冻结查询范围，避免混入其它租户或过滤结果。
// 参数说明：
// - encoded：已校验完整 JSON 的有界响应。
// - query：用于本次发送的冻结条件与有效页大小。
// 返回：字段、记录和 token 全部合法的页面；任意记录失败拒绝整页，不发布部分结果。
func decodeQueryPage(encoded []byte, query QueryRequest) (QueryPage, error) {
	fields, err := protocolObject(encoded, []string{"sagas", "next_page_token"})
	if err != nil || len(fields) != 2 {
		return QueryPage{}, ErrQueryPage
	}
	rows, err := protocolArray(fields["sagas"], query.PageSize)
	if err != nil {
		return QueryPage{}, ErrQueryPage
	}
	next, err := pageToken(fields["next_page_token"])
	if err != nil || next != "" && (len(rows) == 0 || next == query.PageToken) {
		return QueryPage{}, ErrQueryPage
	}
	page := QueryPage{
		sagas: make([]Snapshot, 0, len(rows)),
		next:  next,
	}
	seen := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		value, err := decodeSnapshot(row)
		if err != nil || value.TenantID != query.TenantID || query.Workflow != "" && value.Workflow != query.Workflow ||
			len(query.Statuses) != 0 && !slices.Contains(query.Statuses, value.Status) ||
			!value.CreatedAtMillis.Present || !value.UpdatedAtMillis.Present {
			return QueryPage{}, ErrQueryPage
		}
		// 服务端按微秒左闭右开过滤，再投影到毫秒；等于上界的投影仍可能来自合法的亚毫秒记录。
		// 两端相等的原始区间本身为空，不能使用投影舍入放行任何记录。
		if query.CreatedFromMillis.Present && value.CreatedAtMillis.Value < query.CreatedFromMillis.Value ||
			query.CreatedToMillis.Present && value.CreatedAtMillis.Value > query.CreatedToMillis.Value ||
			query.CreatedFromMillis.Present && query.CreatedToMillis.Present && query.CreatedFromMillis.Value == query.CreatedToMillis.Value {
			return QueryPage{}, ErrQueryPage
		}
		if _, duplicate := seen[value.SagaID]; duplicate {
			return QueryPage{}, ErrQueryPage
		}
		seen[value.SagaID] = struct{}{}
		page.sagas = append(page.sagas, value)
	}
	return page, nil
}

// protocolArray 业务作用：在解析下一条记录前限制页面项数，不先构造无界记录集合再检查容量。
// 参数说明：
// - raw：已通过完整文档校验的数组字段。
// - maximum：允许的最大记录数。
// 返回：最多 maximum 条原始记录；null、其它根类型及超页拒绝。
func protocolArray(raw json.RawMessage, maximum int) ([]json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('[') {
		return nil, ErrQueryPage
	}
	rows := make([]json.RawMessage, 0)
	for decoder.More() {
		if len(rows) >= maximum {
			return nil, ErrQueryPage
		}
		var row json.RawMessage
		if err := decoder.Decode(&row); err != nil {
			return nil, ErrQueryPage
		}
		rows = append(rows, row)
	}
	token, err = decoder.Token()
	if err != nil || token != json.Delim(']') {
		return nil, ErrQueryPage
	}
	return rows, nil
}

// pageToken 业务作用：保留服务端不透明分页资格的原值，不解析、重签或 trim token。
// 参数说明：
// - raw：响应 token 字段，允许 null 或空字符串表示末页。
// 返回：有界原始 token 或末页空值；类型、空白、控制字符或容量非法时拒绝。
func pageToken(raw json.RawMessage) (string, error) {
	value, err := optionalString(raw)
	if err != nil {
		return "", ErrQueryPage
	}
	if !value.Present || value.Value == "" {
		return "", nil
	}
	if !validOpaque(value.Value, 4161) {
		return "", ErrQueryPage
	}
	return value.Value, nil
}

// Sagas 业务作用：向业务交付完整页面的独立值副本，防止外部修改已确认集合。
// 参数说明: 无。
// 返回：记录切片副本，其中每条快照不含可变引用。
func (p QueryPage) Sagas() []Snapshot {
	return slices.Clone(p.sagas)
}

// NextPageToken 业务作用：交付后续页资格，由调用方在同一过滤范围和总预算内继续读取。
// 参数说明: 无。
// 返回：原始不透明 token；空字符串表示没有后续页。
func (p QueryPage) NextPageToken() string {
	return p.next
}

// String 业务作用：观察页面规模时隐藏实例身份和分页 token。
// 参数说明: 无。
// 返回：仅有记录数的脱敏摘要。
func (p QueryPage) String() string {
	return fmt.Sprintf("nasaga.QueryPage{records:%d}", len(p.sagas))
}

// GoString 业务作用：阻止详细格式化展开页面中的实例和分页资格。
// 参数说明: 无。
// 返回：与 String 相同的脱敏摘要。
func (p QueryPage) GoString() string {
	return p.String()
}
