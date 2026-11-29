package nadis

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	json "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
	"github.com/redis/go-redis/v9"
)

// StreamEventDefault 是普通 Redis Stream 默认发布的物理事件字段。
const StreamEventDefault = "msg"

// StreamPublishItem 是写入同一 Stream 条目的一个事件及其 JSON 业务值。
type StreamPublishItem struct {
	Event string
	Data  any
}

type streamEnvelope struct {
	Topic string         `json:"topic"`
	Data  jsontext.Value `json:"data"`
}

type streamAppendCommand struct {
	redisCommandOnce
}

// PublishStream 业务作用：将业务值包装成普通事件信封，以事件名为字段向固定 Stream 追加一条记录。
// 参数说明：
// - ctx：选址、派发及回执的调用预算。
// - client：调用者拥有的实际 Redis 来源，支持单节点和 Cluster。
// - stream：非空 Redis Stream key，同时作为信封 topic。
// - event：非空物理事件字段，用于订阅侧分发。
// - message：进入信封 data 的业务值，须能编码为非 null 的 JSON。
// 返回：成功返回经过校验的 XADD ID。编码或选址失败时未追加，传输失败可能已追加且不自动重发。
func PublishStream(ctx context.Context, client redis.UniversalClient, stream, event string, message any) (string, error) {
	body, err := encodeStreamEvent(stream, event, message)
	if err != nil {
		return "", err
	}
	return sendStreamAppend(ctx, client, stream, []any{"XADD", stream, "*", event, body})
}

// PublishStreamDefault 业务作用：以 msg 作为普通 Stream 的事件字段追加一条业务信封。
// 参数说明：
// - ctx：选址、传输和回执预算。
// - client：原物理 Redis 来源。
// - stream：目标 Stream key。
// - message：可编码为非 null JSON 的业务值。
// 返回：实际追加身份或原发布错误，未知结果不授权重放。
func PublishStreamDefault(ctx context.Context, client redis.UniversalClient, stream string, message any) (string, error) {
	return PublishStream(ctx, client, stream, StreamEventDefault, message)
}

// PublishStreamMany 业务作用：把多个有序事件写在同一次 XADD 中，包括同一条目内重复的事件名。
// 参数说明：
// - ctx：选址、传输和回执预算。
// - client：原物理 Redis 来源。
// - stream：所有信封共用的物理 Stream key。
// - events：按输入顺序放入同一条目的字段和值。
// 返回：全部字段编码成功后只发送一次，返回共享 ID。任何字段本地拒绝时不发送部分条目。
func PublishStreamMany(ctx context.Context, client redis.UniversalClient, stream string, events []StreamPublishItem) (string, error) {
	if len(events) == 0 {
		return "", newErr(KindConfig, "Stream 发布需要至少一个事件")
	}
	args := make([]any, 0, 3+2*len(events))
	args = append(args, "XADD", stream, "*")
	for _, item := range events {
		body, err := encodeStreamEvent(stream, item.Event, item.Data)
		if err != nil {
			return "", err
		}
		args = append(args, item.Event, body)
	}
	return sendStreamAppend(ctx, client, stream, args)
}

// PublishStreamEvent 业务作用：向显式批会话加入一个采用普通 Stream 事件字段的业务信封。
// 参数说明：
// - ctx：当前会话参数检查和可能触发的合批发送范围。
// - stream：物理 Stream key 和信封 topic。
// - event：业务事件的物理字段名。
// - message：需编码为非 null JSON 的业务值。
// 返回：单次可校验的追加 ID 票据。编码和会话拒绝在入队前即体现在票据，回执不完整时不自动重放。
func (s *Session) PublishStreamEvent(ctx context.Context, stream, event string, message any) Ticket[string] {
	if ctx == nil || s == nil || s.client == nil {
		return errTicket[string](newErr(KindConfig, "Stream 批会话或调用范围无效"))
	}
	if s.executed {
		return errTicket[string](newErr(KindNotExecuted, "Stream 批会话已结束"))
	}
	if err := ctx.Err(); err != nil {
		return errTicket[string](&NedisError{
			Kind:    KindNotExecuted,
			Msg:     "Stream 事件未入队",
			Wrapped: err,
		})
	}
	body, err := encodeStreamEvent(stream, event, message)
	if err != nil {
		return errTicket[string](err)
	}

	// 发送前就关闭未知结果重放，避免显式批次断线后重复追加自动 ID。
	cmd := newStreamAppendCommand(ctx, []any{"XADD", stream, "*", event, body})
	size := len("XADD") + len(stream) + len("*") + len(event) + len(body)
	pipe := s.prepare(size)
	if err := pipe.Process(ctx, cmd); err != nil {
		s.count--
		s.bytes -= size
		return errTicket[string](&NedisError{
			Kind:    KindNotExecuted,
			Msg:     "Stream 事件未进入当前批次",
			Wrapped: err,
		})
	}
	return addTicket[string](s, ctx, cmd)
}

// PublishStreamEventDefault 业务作用：在显式批会话中用 msg 字段选择普通 Stream 的默认事件。
// 参数说明：
// - ctx：可能触发批次发送的调用预算。
// - stream：目标 Stream key。
// - message：进入信封 data 的业务值。
// 返回：继承普通 Stream 会话发布的非零 XADD ID 票据与原错误语义。
func (s *Session) PublishStreamEventDefault(ctx context.Context, stream string, message any) Ticket[string] {
	return s.PublishStreamEvent(ctx, stream, StreamEventDefault, message)
}

// encodeStreamEvent 业务作用：让直接和批会话发布共享普通 Stream 信封编码，保证无效业务值在发送前被拦截。
// 参数说明：
// - stream：目标 Stream key，又作为信封 topic。
// - event：物理字段名，不写入信封。
// - message：业务侧提供的 JSON 值或序列化对象。
// 返回：仅含 topic 和 data 的 JSON 信封。无效名称、null 或编码异常返回固定配置错误。
func encodeStreamEvent(stream, event string, message any) (body []byte, err error) {
	if stream == "" || event == "" || !utf8.ValidString(stream) || !utf8.ValidString(event) {
		return nil, newErr(KindConfig, "Stream 和事件须为非空 UTF-8")
	}
	defer func() {
		// 业务序列化是外部回调。异常和错误只在发送前形成固定类别，避免泄露原正文。
		if recover() != nil {
			body = nil
			err = newErr(KindConfig, "Stream 业务值序列化异常")
		}
	}()
	value, err := json.Marshal(message, json.Deterministic(true))
	if err != nil || string(value) == "null" {
		return nil, newErr(KindConfig, "Stream 业务值需要有效的非 null JSON")
	}
	envelope := streamEnvelope{
		Topic: stream,
		Data:  value,
	}
	body, err = json.Marshal(envelope, json.Deterministic(true))
	if err != nil {
		return nil, newErr(KindConfig, "Stream 信封编码失败")
	}
	return body, nil
}

// newStreamAppendCommand 业务作用：固定普通 Stream 追加的原始回复和禁重放传输策略。
// 参数说明：
// - ctx：原命令创建或执行范围。
// - args：已完整编码的 XADD 命令和事件字段。
// 返回：可交给普通命令或显式批会话的同一种响应类型。
func newStreamAppendCommand(ctx context.Context, args []any) streamAppendCommand {
	return streamAppendCommand{redisCommandOnce: redisCommandOnce{Cmd: redis.NewCmd(ctx, args...)}}
}

// Result 业务作用：只认可 Redis 返回的非零完整 Stream 身份，避免把其它参数的回包当追加证据。
// 参数说明：无。
// 返回：完整 XADD ID、原服务器错误、传输未知或回执格式错误。
func (c streamAppendCommand) Result() (string, error) {
	reply, err := c.Cmd.Result()
	if err != nil {
		return "", streamAppendFailure(err)
	}
	id, ok := reply.(string)
	if !ok {
		return "", newErr(KindCodec, "Stream 追加回执缺少有效身份")
	}
	milliseconds, sequence, valid := streamIDParts(id)
	if !valid || milliseconds == 0 && sequence == 0 {
		return "", newErr(KindCodec, "Stream 追加回执缺少有效身份")
	}
	return id, nil
}

// sendStreamAppend 业务作用：将一个原始事件条目交给相同来源的物理节点一次，保留真实 Redis 回执。
// 参数说明：
// - ctx：本次选址和发送的共同预算。
// - client：原 Redis 来源。
// - stream：负责路由的确切物理 Stream key。
// - args：完整 XADD 命令，全部字段已经检查与编码。
// 返回：合法原回执；发送前取消或选址失败确定未执行，连接异常保留可能已追加的责任。
func sendStreamAppend(ctx context.Context, client redis.UniversalClient, stream string, args []any) (string, error) {
	if ctx == nil || client == nil {
		return "", newErr(KindConfig, "Redis Stream 来源或调用范围无效")
	}
	if err := ctx.Err(); err != nil {
		return "", &NedisError{
			Kind:    KindNotExecuted,
			Msg:     "Stream 追加未发送",
			Wrapped: err,
		}
	}
	var cluster *redis.ClusterClient
	if source, ok := client.(*redis.ClusterClient); ok {
		if source == nil {
			return "", newErr(KindConfig, "Redis Stream Cluster 来源无效")
		}
		cluster = source
		node, err := cluster.MasterForKey(ctx, stream)
		if err != nil {
			return "", &NedisError{
				Kind:    KindNotExecuted,
				Msg:     "Stream 追加未取得原主节点",
				Wrapped: err,
			}
		}
		client = node
	} else if source, ok := client.(*redis.Client); ok && source == nil {
		return "", newErr(KindConfig, "Redis Stream 来源无效")
	}
	if err := ctx.Err(); err != nil {
		return "", &NedisError{
			Kind:    KindNotExecuted,
			Msg:     "Stream 追加未发送",
			Wrapped: err,
		}
	}

	// 直接发送到已选定的原节点。网络失去回执时不能用新的自动 ID 重新追加。
	cmd := newStreamAppendCommand(ctx, args)
	if err := client.Process(ctx, cmd); err != nil {
		if cluster != nil && (redis.HasErrorPrefix(err, "MOVED ") || redis.HasErrorPrefix(err, "ASK ")) {
			// 原拒绝保持独立，只为后续的新命令更新拓扑。
			cluster.ReloadState(ctx)
		}
		return "", streamAppendFailure(err)
	}
	return cmd.Result()
}

// streamAppendFailure 业务作用：保留完整的 Redis 命令拒绝与发送后未知之间的责任边界。
// 参数说明：
// - err：可能已经发送的 XADD 调用或回执错误。
// 返回：原确定拒绝或结果未知，不将连接故障当成可以安全重发的证据。
func streamAppendFailure(err error) error {
	var server redis.Error
	if errors.As(err, &server) {
		return err
	}
	return &NedisError{
		Kind:    KindExecutionUnknown,
		Msg:     "Stream 追加缺少原回执",
		Wrapped: err,
	}
}

// streamIDParts 业务作用：把完整 Redis Stream ID 解析为无精度损失的时间和序号。
// 参数说明：
// - id：形如十进制毫秒与序号的原始身份。
// 返回：仅接受完整的两个无符号分量，读取、追加和确认方分别裁决零值含义。
func streamIDParts(id string) (uint64, uint64, bool) {
	millis, seq, found := strings.Cut(id, "-")
	if !found {
		return 0, 0, false
	}
	milliseconds, first := strconv.ParseUint(millis, 10, 64)
	sequence, second := strconv.ParseUint(seq, 10, 64)
	return milliseconds, sequence, first == nil && second == nil
}
