package nasaga_runtime

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
	"nasa/nadis"
	outbox "nasa/naoutbox-core"
)

var ErrStreamReceipt = errors.New("nasaga: stream settlement unconfirmed")

type StreamCommandOptions struct {
	Stream              string
	Group               string
	Consumer            string
	DeadLetter          string
	MarkerPrefix        string
	KeyTag              string
	Route               ParticipantCommandRoute
	VerificationKeys    map[string][]byte
	ExclusiveProducer   bool
	ReplayFromBeginning bool
	Batch               int
	Block               time.Duration
	MinIdle             time.Duration
	HandlerTimeout      time.Duration
	MarkerTTL           time.Duration
}

type StreamPollReport struct {
	Reclaimed      int
	DeletedPending int
	Handled        int
	Acked          int
	Duplicates     int
	Retained       int
	DeadLettered   int
}

type StreamCommandConsumer struct {
	client  redis.UniversalClient
	config  StreamCommandOptions
	cursor  string
	polling atomic.Bool
}

type StreamResultOptions struct {
	Stream            string
	KeyTag            string
	KeyID             string
	Key               []byte
	ExclusiveProducer bool
}

type StreamResultPublisher struct {
	client redis.UniversalClient
	config StreamResultOptions
}

// validStreamName 业务作用：限制键名与首个 Redis hash tag，避免多键结算跨槽。
// 参数说明：
// - name：完整键名或去重前缀。
// - tag：集群实际使用的标签，单节点可省略。
// 返回：名称符合协议且首对花括号命中指定标签时为真。
func validStreamName(name, tag string) bool {
	if name == "" || len(name) > 190 || !utf8.ValidString(name) || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return false
	}
	if tag == "" {
		return true
	}
	_, rest, ok := strings.Cut(name, "{")
	actual, _, closed := strings.Cut(rest, "}")
	return ok && closed && actual == tag && len(tag) <= 64 && !strings.ContainsAny(tag, "{}")
}

// streamMAC 业务作用：逐段绑定流、事件身份、原文字节和链路存在性，避免拼接歧义。
// 参数说明：
// - key：指定生产者的 HMAC 密钥。
// - stream：目标流全名。
// - id：业务事件标识。
// - event：协议类型。
// - payload：未经再次序列化的正文。
// - trace：可选链路，缺席与显式空串分别签名。
// 返回：用于恒定时间比对的 SHA-256 消息认证码。
func streamMAC(key []byte, stream, id, event string, payload []byte, trace *string) []byte {
	present, value := "0", ""
	if trace != nil {
		present, value = "1", *trace
	}
	mac := hmac.New(sha256.New, key)
	var size [8]byte
	for _, field := range [][]byte{[]byte(stream), []byte(id), []byte(event), payload, []byte(present), []byte(value)} {
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		mac.Write(size[:])
		mac.Write(field)
	}
	return mac.Sum(nil)
}

// NewStreamResultPublisher 业务作用：冻结参与方结果目的地和独占写入或消息认证策略。
// 参数说明：
// - client：宿主持有的 Redis 客户端。
// - options：目标流、集群标签及认证方式。
// 返回：可供 Outbox 派发的发布器，混用或缺失认证材料时拒绝。
func NewStreamResultPublisher(client redis.UniversalClient, options StreamResultOptions) (*StreamResultPublisher, error) {
	if client == nil || !validStreamName(options.Stream, options.KeyTag) ||
		options.ExclusiveProducer && (options.KeyID != "" || len(options.Key) != 0) ||
		!options.ExclusiveProducer && (!validStructured(options.KeyID) || len(options.Key) == 0) {
		return nil, ErrParticipantExecutionConfig
	}
	options.Key = bytes.Clone(options.Key)
	return &StreamResultPublisher{
		client: client,
		config: options,
	}, nil
}

// Publish 业务作用：验证原始结果事件并在同一次 XADD 中写入完整认证材料。
// 参数说明：
// - ctx：派发轮次的取消及期限。
// - event：原事务写入的结果。
// 返回：仅 Redis 回执有效时成功，合同破损终止，写入未知时保持重投。
func (p *StreamResultPublisher) Publish(ctx context.Context, event outbox.OutboxEvent) error {
	if p == nil || p.client == nil || ctx == nil {
		return outbox.NewTransientPublishError(ErrParticipantExecutionConfig)
	}
	result, _, err := readParticipantResultEvent(event)
	if err != nil {
		return outbox.NewTerminalPublishError(err)
	}
	c := p.config
	fields := []any{"event", participantResultType, "event_id", result.eventID, "payload", result.body}
	if event.Traceparent != nil {
		fields = append(fields, "traceparent", *event.Traceparent)
	}
	if !c.ExclusiveProducer {
		sig := streamMAC(c.Key, c.Stream, result.eventID, participantResultType, result.body, event.Traceparent)
		fields = append(fields, "key_id", c.KeyID, "sig", hex.EncodeToString(sig))
	}
	// 发送失败或等待取消不能推断 Redis 未写入，重试保留原事件身份。
	id, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: c.Stream,
		Values: fields,
	}).Result()
	if err != nil || id == "" {
		return outbox.NewTransientPublishError(ErrStreamReceipt)
	}
	return nil
}

// NewStreamCommandConsumer 业务作用：冻结单一协调者的认证密钥集合、路由、恢复及停机预算。
// 参数说明：
// - client：宿主提供的单节点或集群客户端。
// - c：消息认证与独占写入声明二选一，所有轮次均有界。
// 返回：尚未建组的消费对象，配置非法或缺少同槽条件时拒绝。
func NewStreamCommandConsumer(client redis.UniversalClient, c StreamCommandOptions) (*StreamCommandConsumer, error) {
	_, cluster := client.(*redis.ClusterClient)
	if client == nil || cluster && c.KeyTag == "" || !c.Route.valid() ||
		!validStreamName(c.Stream, c.KeyTag) || !validStreamName(c.DeadLetter, c.KeyTag) || !validStreamName(c.MarkerPrefix, c.KeyTag) ||
		c.Stream == c.DeadLetter || strings.HasPrefix(c.Stream, c.MarkerPrefix+":") || strings.HasPrefix(c.DeadLetter, c.MarkerPrefix+":") ||
		c.Group == "" || len(c.Group) > 128 || !utf8.ValidString(c.Group) || c.Consumer == "" || len(c.Consumer) > 128 || !utf8.ValidString(c.Consumer) ||
		c.Batch < 1 || c.Batch > 10000 || c.Block < time.Millisecond || c.Block > time.Minute || c.MinIdle < time.Millisecond ||
		c.Block%time.Millisecond != 0 || c.MinIdle%time.Millisecond != 0 || c.HandlerTimeout%time.Millisecond != 0 ||
		c.HandlerTimeout < time.Millisecond || c.HandlerTimeout > time.Minute || c.HandlerTimeout*time.Duration(c.Batch) > time.Hour ||
		c.MarkerTTL < time.Second || c.MarkerTTL%time.Second != 0 || c.ExclusiveProducer != (len(c.VerificationKeys) == 0) {
		return nil, ErrParticipantExecutionConfig
	}
	keys := make(map[string][]byte, len(c.VerificationKeys))
	for id, key := range c.VerificationKeys {
		if !validStructured(id) || len(key) == 0 {
			return nil, ErrParticipantExecutionConfig
		}
		keys[id] = bytes.Clone(key)
	}
	c.VerificationKeys = keys
	return &StreamCommandConsumer{
		client: client,
		config: c,
		cursor: "0-0",
	}, nil
}

// EnsureGroup 业务作用：在原流建立消费组，不重置已有组的前沿或待确认记录。
// 参数说明：
// - ctx：建组期限。
// 返回：创建成功或已存在时成功，其它失败保留原错误。
func (s *StreamCommandConsumer) EnsureGroup(ctx context.Context) error {
	c := s.config
	start := "$"
	if c.ReplayFromBeginning {
		start = "0-0"
	}
	err := s.client.XGroupCreateMkStream(ctx, c.Stream, c.Group, start).Err()
	if redis.HasErrorPrefix(err, "BUSYGROUP") {
		return nil
	}
	return err
}

// Backlog 业务作用：统计本组未确认条目和最早条目的生成时刻。
// 参数说明：
// - ctx：读取组状态的期限。
// 返回：待确认数、最早时刻及查询错误，空组的最早时刻为零值。
func (s *StreamCommandConsumer) Backlog(ctx context.Context) (int64, time.Time, error) {
	pending, err := s.client.XPending(ctx, s.config.Stream, s.config.Group).Result()
	if err != nil || pending.Count == 0 {
		return 0, time.Time{}, err
	}
	ms, _, _ := strings.Cut(pending.Lower, "-")
	value, err := strconv.ParseInt(ms, 10, 64)
	if err != nil {
		return pending.Count, time.Time{}, err
	}
	return pending.Count, time.UnixMilli(value), nil
}

// PollOnce 业务作用：优先重领超时责任，再读取一批新消息，同一消费者串行推进恢复游标。
// 参数说明：
// - ctx：整轮取消与共享期限。
// 返回：已确认、保留和隔离数量，通信失败时返回部分事实并保留原组恢复权。
func (s *StreamCommandConsumer) PollOnce(ctx context.Context) (StreamPollReport, error) {
	var report StreamPollReport
	if ctx == nil || !s.polling.CompareAndSwap(false, true) {
		return report, ErrParticipantExecutionUnavailable
	}
	defer s.polling.Store(false)
	c := s.config
	// 读取原始回复保留重复字段和已删除的 PEL 记录，避免 map 折叠改变签名含义。
	parts, err := s.client.Do(ctx, "XAUTOCLAIM", c.Stream, c.Group, c.Consumer, c.MinIdle.Milliseconds(), s.cursor, "COUNT", c.Batch).Slice()
	if err != nil {
		return report, err
	}
	if len(parts) != 2 && len(parts) != 3 {
		return report, ErrStreamReceipt
	}
	cursor, ok := parts[0].(string)
	entries, valid := parts[1].([]any)
	if !ok || !valid || cursor == "" {
		return report, ErrStreamReceipt
	}
	if len(parts) == 3 {
		deleted, ok := parts[2].([]any)
		if !ok {
			return report, ErrStreamReceipt
		}
		report.DeletedPending = len(deleted)
	}
	s.cursor = cursor
	for _, raw := range entries {
		entry, err := claimedStreamEntry(raw)
		if err != nil {
			return report, err
		}
		report.Reclaimed++
		if err := s.settle(ctx, entry, &report); err != nil {
			return report, err
		}
	}
	fresh, err := nadis.ReadStreamGroup(ctx, s.client, c.Stream, c.Group, c.Consumer, ">", c.Batch, c.Block)
	if err != nil {
		return report, err
	}
	for _, entry := range fresh {
		if err := s.settle(ctx, entry, &report); err != nil {
			return report, err
		}
	}
	return report, nil
}

// claimedStreamEntry 业务作用：检查恢复回复的条目边界，保留原始字段顺序和重复性。
// 参数说明：
// - raw：XAUTOCLAIM 返回的单条记录。
// 返回：原始条目，结构缺失时拒绝结算该位置。
func claimedStreamEntry(raw any) (nadis.StreamEntry, error) {
	var entry nadis.StreamEntry
	parts, ok := raw.([]any)
	if !ok || len(parts) != 2 {
		return entry, ErrStreamReceipt
	}
	id, ok := parts[0].(string)
	fields, valid := parts[1].([]any)
	if !ok || !valid || id == "" || len(fields)%2 != 0 {
		return entry, ErrStreamReceipt
	}
	entry.ID = id
	for i := 0; i < len(fields); i += 2 {
		name, ok := fields[i].(string)
		value, valid := fields[i+1].(string)
		if !ok || !valid {
			return entry, ErrStreamReceipt
		}
		entry.Fields = append(entry.Fields, nadis.StreamField{
			Event: name,
			Raw:   []byte(value),
		})
	}
	return entry, nil
}

// 复验 PEL 归属后才能结算。确定性拒绝先写入死信和去重标志，再释放原组责任。
const settleStreamScript = `
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending ~= 1 or pending[1][2] ~= ARGV[3] then
    return 0
end
if #KEYS == 3 and redis.call('EXISTS', KEYS[3]) == 0 then
    redis.call('XADD', KEYS[2], '*', 'event_id', ARGV[4], 'reason', ARGV[5], 'payload', ARGV[6])
    redis.call('SET', KEYS[3], ARGV[2], 'EX', ARGV[7])
end
return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
`

// settle 业务作用：只在事务提交或确定性隔离后确认原消费组条目。
// 参数说明：
// - ctx：本轮剩余预算。
// - entry：已领取的原始条目。
// - report：本轮已经得到证明的投递统计。
// 返回：暂时失败保留在 PEL，丧失归属或未收到结算回执时停止本轮。
func (s *StreamCommandConsumer) settle(ctx context.Context, entry nadis.StreamEntry, report *StreamPollReport) error {
	c := s.config
	report.Handled++
	fields := make(map[string][]byte)
	duplicate := false
	for _, field := range entry.Fields {
		if _, ok := fields[field.Event]; ok {
			duplicate = true
		}
		fields[field.Event] = field.Raw
	}
	eventID := string(fields["event_id"])
	reason := "saga_stream_duplicate_field"
	if !duplicate {
		reason = s.verify(fields)
	}
	if reason == "" {
		trace := string(fields["traceparent"])
		if !validTraceparent(trace) {
			trace = ""
		}
		attempt, cancel := context.WithTimeout(ctx, c.HandlerTimeout)
		outcome, err := c.Route.deliver(attempt, fields["payload"], eventID, trace)
		expired := attempt.Err() != nil
		cancel()
		switch {
		case expired:
			report.Retained++
			return nil
		case errors.Is(err, ErrParticipantExecutionContract):
			reason = "saga_command_route_unauthorized"
		case err != nil || outcome != ParticipantDeliveryCommitted && outcome != ParticipantDeliveryDuplicate:
			// 包括普通事务失败在内的全部未确定消息都由消费组持有，不能转成隔离确认。
			report.Retained++
			return nil
		case outcome == ParticipantDeliveryDuplicate:
			report.Duplicates++
		}
	}
	keys := []string{c.Stream}
	args := []any{c.Group, entry.ID, c.Consumer}
	if reason != "" {
		if !validStructured(eventID) {
			eventID = "entry:" + entry.ID
		}
		keys = append(keys, c.DeadLetter, c.MarkerPrefix+":"+eventID)
		args = append(args, eventID, reason, fields["payload"], int64(c.MarkerTTL/time.Second))
	}
	// 同槽脚本检查当前消费者，旧消费者不得确认已经转给其他副本的消息。
	ack, err := s.client.Eval(ctx, settleStreamScript, keys, args...).Int64()
	if err != nil || ack != 1 {
		return ErrStreamReceipt
	}
	if reason != "" {
		report.DeadLettered++
	} else {
		report.Acked++
	}
	return nil
}

// verify 业务作用：在解码业务命令前验证该流绑定的来源和认证字节。
// 参数说明：
// - fields：拒绝重复名称后的原始字段。
// 返回：通过时为空，失败返回固定隔离原因，不暴露密钥或载荷。
func (s *StreamCommandConsumer) verify(fields map[string][]byte) string {
	c := s.config
	id := string(fields["event_id"])
	if !validStructured(id) || string(fields["event"]) != participantCommandType || len(fields["payload"]) == 0 || len(fields["payload"]) > c.Route.MaxCommandBytes {
		return "saga_stream_envelope_invalid"
	}
	if c.ExclusiveProducer {
		return ""
	}
	key, ok := c.VerificationKeys[string(fields["key_id"])]
	if !ok {
		return "saga_stream_signature_key_unknown"
	}
	var trace *string
	if raw, ok := fields["traceparent"]; ok {
		value := string(raw)
		trace = &value
	}
	if len(fields["sig"]) != sha256.Size*2 {
		return "saga_stream_signature_invalid"
	}
	signature, err := hex.DecodeString(string(fields["sig"]))
	if err != nil || !hmac.Equal(signature, streamMAC(key, c.Stream, id, participantCommandType, fields["payload"], trace)) {
		return "saga_stream_signature_invalid"
	}
	return ""
}

// TrimStreamByGroupFrontier 业务作用：按全部消费组的最小安全前沿裁剪已处理前缀。
// 参数说明：
// - ctx：本次查询与裁剪的共享期限。
// - client：持有目标流的 Redis 客户端。
// - stream：允许裁剪的源流。
// 返回：实际删除数，无组或证据不全时不删除，通信失败不推断删除结果。
func TrimStreamByGroupFrontier(ctx context.Context, client redis.UniversalClient, stream string) (int64, error) {
	if ctx == nil || client == nil || !validStreamName(stream, "") {
		return 0, ErrParticipantExecutionConfig
	}
	// 组进度、最早未确认和裁剪必须在同一原子操作内完成。按十进制位数比较避免 Lua 浮点丢失大序号。
	return client.Eval(ctx, `
local function earlier(a, b)
    local am, asq = string.match(a, '^(%d+)%-(%d+)$')
    local bm, bsq = string.match(b, '^(%d+)%-(%d+)$')
    if #am ~= #bm then
        return #am < #bm
    end
    if am ~= bm then
        return am < bm
    end
    if #asq ~= #bsq then
        return #asq < #bsq
    end
    return asq < bsq
end
local frontier
for _, group in ipairs(redis.call('XINFO','GROUPS',KEYS[1])) do
    local meta = {}
    for i = 1, #group, 2 do
        meta[group[i]] = group[i+1]
    end
    local candidate = meta['last-delivered-id']
    if not candidate or not meta.name then
        return 0
    end
    local pending = redis.call('XPENDING', KEYS[1], meta.name)
    if pending[1] > 0 and earlier(pending[2], candidate) then
        candidate = pending[2]
    end
    if not frontier or earlier(candidate, frontier) then
        frontier = candidate
    end
end
if not frontier then
    return 0
end
return redis.call('XTRIM', KEYS[1], 'MINID', frontier)
`, []string{stream}).Int64()
}
