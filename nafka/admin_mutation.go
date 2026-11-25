package nafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	ErrAdminOutcomeUnknown = errors.New("Kafka Admin operation outcome is unknown")
	ErrAdminRejected       = errors.New("Kafka broker refused the Admin operation")
	ErrAdminUnsupported    = errors.New("Kafka broker does not support the Admin operation")
	ErrTopicAlreadyExists  = errors.New("Kafka broker reports that the topic already exists")
)

// TopicCreation 区分 broker 确认本次创建和明确同名主题已存在。
type TopicCreation uint8

const (
	TopicCreated TopicCreation = iota + 1
	TopicAlreadyExists
)

type kafkaAdminResult[T any] struct {
	value T
	err   error
}

// ReadOnly 业务作用：将管理视图永久收窄为查询，避免使用同一 broker 的写权限修改业务主题。
// 参数说明: 无。
// 返回：共享原来源及停机边界的只读视图，不改变其它句柄，也没有恢复写入权的入口。
func (a *KafkaAdmin) ReadOnly() *KafkaAdmin {
	if a == nil {
		return nil
	}
	return &KafkaAdmin{
		source:   a.source,
		readOnly: true,
	}
}

// IsReadOnly 业务作用：供宿主检查管理视图是否在本地禁止修改。
// 参数说明: 无。
// 返回：视图不可执行写入时为真。返回假时，broker 仍独立裁决权限。
func (a *KafkaAdmin) IsReadOnly() bool {
	return a == nil || a.source == nil || a.readOnly
}

// CreateTopic 业务作用：将明确主题、分区、副本与初始配置作为一次原生创建提交。
// 参数说明：
// - ctx：准入和调用方等待范围。
// - spec：本次声明的主题与初始配置。
// 返回：broker 明确确认本次创建时成功。同名已存在、权限拒绝和结果未知分别交付。
func (a *KafkaAdmin) CreateTopic(ctx context.Context, spec TopicSpec) error {
	result, err := a.CreateTopicIfAbsent(ctx, spec)
	if err == nil && result == TopicAlreadyExists {
		return ErrTopicAlreadyExists
	}
	return err
}

// CreateTopicIfAbsent 业务作用：让并发初始化者以 broker 的一次确切响应区分新建与已存在。
// 参数说明：
// - ctx：准入和调用方等待范围，结束等待不会撤回已有的远端副作用。
// - spec：确切主题、初始分区、副本及配置。已有主题的配置由 VerifyTopic 独立核对。
// 返回：本次确认结果。没有确切目标响应时保留未知，库内不自动重发。
func (a *KafkaAdmin) CreateTopicIfAbsent(ctx context.Context, spec TopicSpec) (TopicCreation, error) {
	if err := a.ensureAdminWrite(); err != nil {
		return 0, err
	}
	if err := validateTopicSpec(spec); err != nil {
		return 0, err
	}
	target := kmsg.CreateTopicsRequestTopic{
		Topic:             spec.Name,
		NumPartitions:     spec.Partitions,
		ReplicationFactor: int16(spec.ReplicationFactor),
		Configs:           make([]kmsg.CreateTopicsRequestTopicConfig, 0, len(spec.Configs)),
	}
	for _, name := range slices.Sorted(maps.Keys(spec.Configs)) {
		value := spec.Configs[name]
		target.Configs = append(target.Configs, kmsg.CreateTopicsRequestTopicConfig{
			Name:  name,
			Value: &value,
		})
	}
	return mutateKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client, timeout int32) (TopicCreation, error) {
		request := kmsg.NewPtrCreateTopicsRequest()
		request.Topics = []kmsg.CreateTopicsRequestTopic{target}
		request.TimeoutMillis = timeout
		response, err := request.RequestWith(ctx, client)
		if err != nil {
			return 0, adminMutationError(err)
		}
		if response == nil || len(response.Topics) != 1 || response.Topics[0].Topic != target.Topic {
			// 请求成功不证明目标已创建，缺少单一资源结果时只能独立回读。
			return 0, ErrAdminOutcomeUnknown
		}
		code := kerr.ErrorForCode(response.Topics[0].ErrorCode)
		if code == nil {
			return TopicCreated, nil
		}
		if errors.Is(code, kerr.TopicAlreadyExists) {
			return TopicAlreadyExists, nil
		}
		return 0, adminMutationError(code)
	})
}

// ensureAdminWrite 业务作用：在任何原生修改请求之前核对视图授权和来源停止边界。
// 参数说明: 无。
// 返回：开放且具写入能力的视图通过，关闭或只读时拒绝，尚未取得原生连接。
func (a *KafkaAdmin) ensureAdminWrite() error {
	if a == nil || a.source == nil || a.source.admission.Load() {
		return ErrClosed
	}
	if a.readOnly {
		// 本地视图先于原生 broker 资格审查，业务不能借来源 ACL 扩大自身能力。
		return ErrAdminAuthorization
	}
	return nil
}

// mutateKafkaAdmin 业务作用：接管一次管理写入的实际责任，调用退出等待与原生操作退出分别结算。
// 参数说明：
// - ctx：调用方准入及本次等待范围。
// - admin：已明确允许写入的原来源管理视图。
// - send：构造固定预算的请求、提交一次并核验目标实际结果。
// 返回：实际确认或固定拒绝。接管后等待结束报告结果未知，关闭由来源继续排干原请求。
func mutateKafkaAdmin[T any](ctx context.Context, admin *KafkaAdmin, send func(context.Context, *kgo.Client, int32) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		return zero, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	source := admin.source
	lease, err := source.admin.acquire(source, "admin", true)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		lease.release()
		return zero, err
	}
	timeout := min(lease.requestTimeout, 5*time.Minute)
	actual, release := context.WithTimeout(context.Background(), timeout)
	result := make(chan kafkaAdminResult[T], 1)
	// 接管后保留实际原生请求及结束期限。即使调用方不再等待，来源仍保留连接以取得确认。
	go func() {
		value, err := send(actual, lease.client, int32((timeout+time.Millisecond-1)/time.Millisecond))
		release()
		lease.release()
		result <- kafkaAdminResult[T]{
			value: value,
			err:   err,
		}
	}()
	select {
	case reply := <-result:
		return reply.value, reply.err
	case <-ctx.Done():
		select {
		case reply := <-result:
			return reply.value, reply.err
		default:
			return zero, errors.Join(ErrAdminOutcomeUnknown, ctx.Err())
		}
	}
}

// adminMutationError 业务作用：仅以确切原生错误报告已拒绝，将传输和不能确认的结果保留为未知。
// 参数说明：
// - err：管理请求或单资源响应的原生错误。
// 返回：固定的权限、能力、资源不存在、明确拒绝或未知结果，不使用 broker 错误正文。
func adminMutationError(err error) error {
	var code *kerr.Error
	switch {
	case errors.Is(err, kerr.TopicAuthorizationFailed), errors.Is(err, kerr.ClusterAuthorizationFailed):
		return ErrAdminAuthorization
	case errors.Is(err, kerr.UnsupportedVersion):
		return ErrAdminUnsupported
	case errors.Is(err, kerr.UnknownTopicOrPartition):
		return ErrTopicNotFound
	case errors.Is(err, kerr.RequestTimedOut), errors.Is(err, kerr.NetworkException), errors.Is(err, kerr.UnknownServerError):
		return ErrAdminOutcomeUnknown
	case errors.As(err, &code):
		return fmt.Errorf("%w: broker code %d", ErrAdminRejected, code.Code)
	default:
		return ErrAdminOutcomeUnknown
	}
}
