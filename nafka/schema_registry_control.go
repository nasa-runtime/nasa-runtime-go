package nafka

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	json "github.com/go-json-experiment/json"
	"nasa/nabase/httpclient"
)

var (
	ErrSchemaRegistrationDisabled = errors.New("Kafka Schema Registry registration is disabled")
	ErrSchemaRegistrySubject      = errors.New("Kafka Schema Registry subject or version is invalid")
	ErrSchemaRegistryCandidate    = errors.New("Kafka Schema Registry candidate schema is invalid")
	ErrSchemaRegistryWriteUnknown = errors.New("Kafka Schema Registry registration outcome is unknown")
)

type schemaControlReply struct {
	body []byte
	err  error
}

// IsCompatible 业务作用：向所属 Registry 查询候选 schema 对已选版本的兼容性。
// 参数说明：
// - ctx：本次等待范围。
// - subject：Registry 中的目标主题。
// - version：正整数规范文本或 latest。
// - kind：候选定义的协议类型。
// - schema：候选定义的有效 UTF-8 文本。
// 返回：对端确认的兼容布尔值或分类错误，并记录一个独立的控制结局。
func (r *ConfluentSchemaRegistry) IsCompatible(ctx context.Context, subject, version string, kind RegistrySchemaType, schema string) (_ bool, err error) {
	defer func() {
		r.recordSchemaControl(schemaControlCompatibility, err)
	}()
	if version != "latest" {
		number, err := strconv.ParseUint(version, 10, 32)
		if err != nil || number == 0 || strconv.FormatUint(number, 10) != version {
			return false, ErrSchemaRegistrySubject
		}
	}
	body, err := r.controlRequest(ctx, subject, kind, schema, []string{"compatibility", "subjects", url.PathEscape(subject), "versions", version}, false)
	if err != nil {
		return false, err
	}
	var reply struct {
		Compatible *bool `json:"is_compatible"`
	}
	if err := json.Unmarshal(body, &reply); err != nil || reply.Compatible == nil {
		return false, ErrSchemaRegistryResponse
	}
	return *reply.Compatible, nil
}

// Register 业务作用：根据显式授权向所属 Registry 注册候选定义。
// 参数说明：
// - ctx：本次等待范围，结束等待不撤销可能已经发生的远端写入。
// - subject：目标定义的 Registry 主题。
// - kind：候选定义的协议类型。
// - schema：候选定义的有效 UTF-8 文本。
// 返回：仅以对端确认的正 ID 宣告成功，并记录一个控制结局。已移交而未确认时报告结果未知，调用不自动重试。
func (r *ConfluentSchemaRegistry) Register(ctx context.Context, subject string, kind RegistrySchemaType, schema string) (_ int32, err error) {
	defer func() {
		r.recordSchemaControl(schemaControlRegister, err)
	}()
	if r == nil || r.client == nil {
		return 0, ErrSchemaRegistryClosed
	}
	select {
	case <-r.lookups.stopping:
		return 0, ErrSchemaRegistryClosed
	default:
	}
	if !r.autoRegister {
		// 解析或消费消息的能力不能隐式注册 schema，只有独立控制面显式授权才允许写入。
		return 0, ErrSchemaRegistrationDisabled
	}
	body, err := r.controlRequest(ctx, subject, kind, schema, []string{"subjects", url.PathEscape(subject), "versions"}, true)
	if err != nil {
		return 0, err
	}
	var reply struct {
		ID int32 `json:"id"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return 0, errors.Join(ErrSchemaRegistryWriteUnknown, ErrSchemaRegistryResponse)
	}
	if reply.ID <= 0 {
		return 0, errors.Join(ErrSchemaRegistryWriteUnknown, ErrSchemaID)
	}
	return reply.ID, nil
}

// controlRequest 业务作用：在查读与控制共用的实际额度中移交一次不会隐式重放的 HTTP 操作。
// 参数说明：
// - ctx：调用方允许等待的范围。
// - subject：本次操作绑定的主题名。
// - kind：候选定义的固定协议类型。
// - schema：待提交的完整定义文本。
// - path：按固定入口构造并转义好的 Registry 路径段。
// - write：请求可能改变远端注册状态。
// 返回：完整成功应答或固定失败。请求移交后继续持有实际责任直至退出。
func (r *ConfluentSchemaRegistry) controlRequest(ctx context.Context, subject string, kind RegistrySchemaType, schema string, path []string, write bool) ([]byte, error) {
	if r == nil || r.client == nil {
		return nil, ErrSchemaRegistryClosed
	}
	if ctx == nil {
		return nil, ErrSchemaRegistryConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(subject) < 1 || len(subject) > 255 || subject == "." || subject == ".." ||
		!utf8.ValidString(subject) || strings.ContainsRune(subject, '/') || strings.IndexFunc(subject, unicode.IsControl) >= 0 {
		return nil, ErrSchemaRegistrySubject
	}
	if schema == "" || len(schema) > r.maxSchema || !utf8.ValidString(schema) ||
		kind != RegistrySchemaAvro && kind != RegistrySchemaProtobuf && kind != RegistrySchemaJSON {
		return nil, ErrSchemaRegistryCandidate
	}
	lookups := &r.lookups
	lookups.mu.Lock()
	if lookups.closed {
		lookups.mu.Unlock()
		return nil, ErrSchemaRegistryClosed
	}
	if len(lookups.flights)+lookups.controls >= lookups.maxRequests {
		lookups.mu.Unlock()
		return nil, ErrSchemaRegistryCapacity
	}
	lookups.controls++
	lookups.active.Add(1)
	lookups.mu.Unlock()
	transferred := false
	defer func() {
		if !transferred {
			lookups.releaseControl()
		}
	}()
	body, err := json.Marshal(struct {
		Schema string             `json:"schema"`
		Kind   RegistrySchemaType `json:"schemaType"`
	}{
		Schema: schema,
		Kind:   kind,
	})
	if err != nil {
		return nil, ErrSchemaRegistryCandidate
	}
	headers := r.headers.Clone()
	headers.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	request, err := httpclient.NewRequest(httpclient.RequestConfig{
		Method:   http.MethodPost,
		URL:      r.endpoint.JoinPath(path...).String(),
		Headers:  headers,
		Body:     body,
		External: true,
	})
	if err != nil {
		return nil, ErrSchemaRegistryCandidate
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-lookups.stopping:
		return nil, ErrSchemaRegistryClosed
	default:
	}
	result := make(chan schemaControlReply, 1)
	transferred = true
	// 原请求接管后继续持有关闭及容量责任，调用方取消不能把可能已经注册的定义当作未写入。
	go r.completeSchemaControl(request, result)
	select {
	case <-ctx.Done():
		if write {
			return nil, errors.Join(ErrSchemaRegistryWriteUnknown, ctx.Err())
		}
		return nil, ctx.Err()
	case <-lookups.stopping:
		if write {
			return nil, errors.Join(ErrSchemaRegistryWriteUnknown, ErrSchemaRegistryClosed)
		}
		return nil, ErrSchemaRegistryClosed
	case reply := <-result:
		if write && reply.err != nil {
			var status *SchemaRegistryStatusError
			if !errors.As(reply.err, &status) || status.StatusCode < 400 || status.StatusCode >= 500 {
				return nil, errors.Join(ErrSchemaRegistryWriteUnknown, reply.err)
			}
		}
		return reply.body, reply.err
	}
}

// completeSchemaControl 业务作用：保留已移交的控制请求直至实际应答及传输退出。
// 参数说明：
// - request：经过独立 Registry 认证和能力核对的固定请求。
// - result：传递一次最终结果的有界通道，等待者退出时仍可完成。
// 返回：无返回值。交付完毕前保留真实请求责任。
func (r *ConfluentSchemaRegistry) completeSchemaControl(request *httpclient.Request, result chan<- schemaControlReply) {
	response, err := r.sendRegistryHTTP(context.Background(), request)
	var body []byte
	if response != nil {
		body = response.Body
	}
	r.lookups.releaseControl()
	result <- schemaControlReply{
		body: body,
		err:  err,
	}
}

// releaseControl 业务作用：在实际控制操作结束后统一归还 HTTP 与排干额度。
// 参数说明: 无。
// 返回：无返回值。调用方未移交或实际 HTTP 已退出时归还。
func (s *schemaRegistryLookups) releaseControl() {
	s.mu.Lock()
	s.controls--
	s.mu.Unlock()
	s.active.Done()
}
