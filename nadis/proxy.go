package nadis

import (
	"context"
	"sync"
	"time"
	"unicode/utf8"

	json "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
	"github.com/redis/go-redis/v9"
)

// ProxyPoison 选择共享消费组中已确认无法正常处理的消息处置。
type ProxyPoison string

const (
	ProxyPoisonDrop ProxyPoison = "drop"
	ProxyPoisonDLQ  ProxyPoison = "dlq"
)

// ProxyStartOffset 只控制尚未建立的消费组的起始位置。
type ProxyStartOffset string

const (
	ProxyStartNew     ProxyStartOffset = "new"
	ProxyStartHistory ProxyStartOffset = "history"
)

// ProxyConfig 固定共享组的消费者数、批量回收和消息处置预算。
type ProxyConfig struct {
	Consumers           int
	BatchSize           int
	PollIdle            time.Duration
	MaxRedeliver        uint32
	ReclaimMinIdle      time.Duration
	Poison              ProxyPoison
	HandlerTimeout      time.Duration
	MaxStreamLen        *uint64
	RequeueUnregistered bool
	DrainDeadline       time.Duration
}

// DefaultProxyConfig 业务作用：提供共享组竞争消费和回收的默认有界策略。
// 参数说明：无。
// 返回：一个消费者、每批 100 条、失败回收最多五次，并启用共享流近似长度上限。
func DefaultProxyConfig() ProxyConfig {
	limit := uint64(1_000_000)
	return ProxyConfig{
		Consumers:      1,
		BatchSize:      100,
		PollIdle:       200 * time.Millisecond,
		MaxRedeliver:   5,
		ReclaimMinIdle: 30 * time.Second,
		Poison:         ProxyPoisonDrop,
		HandlerTimeout: 10 * time.Second,
		MaxStreamLen:   &limit,
		DrainDeadline:  10 * time.Second,
	}
}

// Validate 业务作用：在建立共享组以前核对有界消费者、领取批量、回收及退出期限。
// 参数说明：
// - stream：需要竞争领取的实际 Redis Stream。
// - group：该 Stream 的确切消费组。
// - offset：仅在建组时使用的起点，零值选择新消息。
// 返回：边界有效时为 nil；非法配置不会开始 Redis 操作。
func (c ProxyConfig) Validate(stream, group string, offset ProxyStartOffset) error {
	if !validStreamConsumerName(stream) || !validStreamConsumerName(group) ||
		c.Consumers < 1 || c.Consumers > 256 || c.BatchSize < 1 || c.BatchSize > maxStreamReadCount ||
		c.MaxRedeliver == 0 || c.MaxStreamLen != nil && *c.MaxStreamLen == 0 {
		return newErr(KindConfig, "Proxy 来源、分组或容量无效")
	}
	if offset != "" && offset != ProxyStartNew && offset != ProxyStartHistory ||
		c.Poison != "" && c.Poison != ProxyPoisonDrop && c.Poison != ProxyPoisonDLQ {
		return newErr(KindConfig, "Proxy 起点或毒消息策略无效")
	}
	const maxInterval = 365 * 24 * time.Hour
	for _, value := range []time.Duration{c.PollIdle, c.ReclaimMinIdle, c.HandlerTimeout, c.DrainDeadline} {
		if value <= 0 || value > maxInterval || value%time.Millisecond != 0 {
			return newErr(KindConfig, "Proxy 轮询、处理、回收与退出期限须为有效的正毫秒")
		}
	}
	if c.ReclaimMinIdle <= c.HandlerTimeout {
		return newErr(KindConfig, "Proxy 回收闲置阈值须大于处理期限")
	}
	return nil
}

// PreparedProxy 持有已确认的固定共享组。准备只建立组，消费与回收另行开放。
type PreparedProxy struct {
	source  redis.UniversalClient
	stream  string
	group   string
	config  ProxyConfig
	mu      sync.Mutex
	started bool
}

// PrepareProxy 业务作用：在确切来源上准备共享 Stream 和消费组，尚不启动任何领取任务。
// 参数说明：
// - ctx：物理主节点选址与建组的共同预算。
// - source：应用或独立调用者拥有的原 Redis 客户端。
// - stream：需要竞争读取的物理 Stream。
// - group：在该 Stream 中保留待确认消息的消费组。
// - config：要冻结的有界消费、处置、回收和退出配置。
// - offset：用于尚不存在的组的起点，已经存在时保留原位点与 PEL。
// 返回：收到 OK 或明确已存在事实后交付准备态，其它错误不能开启消费。
func PrepareProxy(ctx context.Context, source redis.UniversalClient, stream, group string, config ProxyConfig,
	offset ProxyStartOffset) (*PreparedProxy, error) {
	if err := config.Validate(stream, group, offset); err != nil {
		return nil, err
	}
	if config.MaxStreamLen != nil {
		limit := *config.MaxStreamLen
		config.MaxStreamLen = &limit
	}
	node, cluster, err := streamNode(ctx, source, stream)
	if err != nil {
		return nil, err
	}
	start := "$"
	if offset == ProxyStartHistory {
		start = "0-0"
	}
	// 只有确认原共享组存在后才交付准备态。失败不授权任何消费或重置已有组。
	if err := ensureStreamGroup(ctx, node, cluster, stream, group, start); err != nil {
		return nil, err
	}
	return &PreparedProxy{
		source: source,
		stream: stream,
		group:  group,
		config: config,
	}, nil
}

// Publish 业务作用：向已准备共享 Stream 追加按主题与事件分发的标准业务记录。
// 参数说明：
// - ctx：原选址、单次写入和回执的共同预算。
// - topic：用于匹配消费路由的非空主题，可不同于物理键。
// - event：主题内的非空事件名。
// - data：业务 JSON 值，可以明确为 null。
// 返回：确认成功的非零完整 Redis ID。发送后异常使用发布未知，不能自动重放。
func (p *PreparedProxy) Publish(ctx context.Context, topic, event string, data any) (string, error) {
	if p == nil || p.source == nil {
		return "", newErr(KindConfig, "Proxy 尚未获得原共享组")
	}
	return publishProxy(ctx, p.source, p.stream, topic, event, data, p.config.MaxStreamLen)
}

type proxyEnvelope struct {
	Topic       string                    `json:"topic"`
	Event       string                    `json:"event"`
	Data        jsontext.Value            `json:"data"`
	Passthrough map[string]jsontext.Value `json:"passthrough,omitempty"`
}

// publishProxy 业务作用：向固定物理共享 Stream 单次写入 data 字段信封并核对原 XADD 回执。
// 参数说明：
// - ctx：固定来源选址和派发预算。
// - source：调用者拥有的确切 Redis 来源。
// - stream：实际共享 Stream key。
// - topic：逻辑消费主题。
// - event：逻辑消费事件。
// - data：业务侧传入的 JSON 值。
// - limit：配置明确给出的近似保留条数，省略时不裁剪。
// 返回：合法完整 ID。已经调用 Redis 后失去可信结果时固定报告发布未知。
func publishProxy(ctx context.Context, source redis.UniversalClient, stream, topic, event string, data any, limit *uint64) (string, error) {
	if topic == "" || event == "" || !utf8.ValidString(topic) || !utf8.ValidString(event) {
		return "", newErr(KindConfig, "Proxy 发布需要非空 UTF-8 主题和事件")
	}
	body, err := encodeProxyEnvelope(topic, event, data)
	if err != nil {
		return "", err
	}
	node, cluster, err := streamNode(ctx, source, stream)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", &NedisError{
			Kind:    KindNotExecuted,
			Msg:     "Proxy 发布未派发",
			Wrapped: err,
		}
	}
	args := []any{"XADD", stream}
	if limit != nil {
		args = append(args, "MAXLEN", "~", *limit)
	}
	args = append(args, "*", "data", body)

	// 发送自动身份的写入只尝试一次。中断或畸形回复无法证明可以重新追加。
	cmd := newStreamAppendCommand(ctx, args)
	if err := node.Process(ctx, cmd); err != nil {
		refreshStreamRoute(ctx, cluster, err)
		return "", newErr(KindPublishIndeterminate, "Proxy 追加未取得可信回执")
	}
	id, err := cmd.Result()
	if err != nil {
		return "", newErr(KindPublishIndeterminate, "Proxy 追加返回无效条目身份")
	}
	return id, nil
}

// encodeProxyEnvelope 业务作用：将业务值转换为共享组标准信封并隔离序列化错误正文。
// 参数说明：
// - topic：已校验的业务路由主题。
// - event：已校验的业务事件名。
// - data：业务侧提供的 JSON 数据。
// 返回：标准 topic、event、data JSON 字节，失败不派发 Redis 命令。
func encodeProxyEnvelope(topic, event string, data any) (body []byte, err error) {
	defer func() {
		// 自定义序列化属于业务回调，异常仅转成固定类别，避免泄露原正文。
		if recover() != nil {
			body = nil
			err = newErr(KindCodec, "Proxy 业务值序列化异常")
		}
	}()
	value, err := json.Marshal(data, json.Deterministic(true))
	if err != nil {
		return nil, newErr(KindCodec, "Proxy 业务值序列化失败")
	}
	body, err = json.Marshal(proxyEnvelope{
		Topic: topic,
		Event: event,
		Data:  value,
	}, json.Deterministic(true))
	if err != nil {
		return nil, newErr(KindCodec, "Proxy 信封编码失败")
	}
	return body, nil
}
