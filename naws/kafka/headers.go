// Package kafka 提供长连接 Kafka 数据面的路由和原文接入。
package kafka

import (
	"context"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nafka"
	proto "nasa/naws-proto"
)

const (
	PushEvent               = "NAWS_PUSH"
	HeaderEvent             = "X-Nasa-WS-Event"
	HeaderRouter            = "X-Nasa-WS-Router"
	HeaderUID               = "X-Nasa-WS-Uid"
	HeaderGroup             = "X-Nasa-WS-Group"
	HeaderExcludeUID        = "X-Nasa-WS-Exclude-Uid"
	HeaderFromUID           = "X-Nasa-WS-From-Uid"
	HeaderFromClient        = "X-Nasa-WS-From-Client"
	HeaderSourceNode        = "X-Nasa-WS-Source-Node"
	HeaderSourceIncarnation = "X-Nasa-WS-Source-Incarnation"
	HeaderTargetNode        = "X-Nasa-WS-Target-Node"
	HeaderSinkID            = "X-Nasa-WS-Sink-Id"
	HeaderMessageMode       = "X-Nasa-WS-Message-Mode"
	HeaderPayloadLayout     = "X-Nasa-WS-Payload-Layout"
	PayloadLayoutRaw        = "raw"
)

var (
	ErrHeaderConfig = errors.New("Kafka socket route header configuration is invalid")
	ErrHeader       = errors.New("Kafka socket route header is invalid")
	ErrHeaderLimit  = errors.New("Kafka socket route header budget is exceeded")
)

var messageModeNames = [...]string{"JSON_BYTES", "VARINT_TLV", "BITPACK_TLV"}

// SourceIdentityPolicy 决定特定数据面入口是否接受来源节点与代际。
type SourceIdentityPolicy uint8

const (
	SourceIdentityForbidden SourceIdentityPolicy = iota
	SourceIdentityOptional
	SourceIdentityRequired
)

// HeaderConfig 设置单条原文的路由上限、可用消息模式和来源身份策略。
type HeaderConfig struct {
	MaxHeaders     int
	MaxHeaderBytes int
	DefaultMode    proto.Mode
	AllowedModes   []proto.Mode
	SourceIdentity SourceIdentityPolicy
}

// DefaultHeaderConfig 业务作用：为普通业务发布方的原文接入提供明确的容量与模式规则。
// 参数说明: 无。
// 返回：独立配置。最多接收 256 个路由头及其共计 16 KiB 名值，默认 BITPACK_TLV，禁止来源身份。
func DefaultHeaderConfig() HeaderConfig {
	return HeaderConfig{
		MaxHeaders:     256,
		MaxHeaderBytes: 16 * 1024,
		DefaultMode:    proto.BitpackTlv,
		AllowedModes:   []proto.Mode{proto.BitpackTlv, proto.VarintTlv},
		SourceIdentity: SourceIdentityForbidden,
	}
}

// HeaderPolicy 保存启动时校验的规则，可由多个路由并发复用。
type HeaderPolicy struct {
	maxHeaders     int
	maxHeaderBytes int
	defaultMode    proto.Mode
	allowedModes   [3]bool
	sourceIdentity SourceIdentityPolicy
}

type headerBudget struct {
	fields int
	bytes  int
}

// reserve 业务作用：从单条路由的剩余容量中接纳一个完整头，供收发两端执行同一预算。
// 参数说明：
// - name：计入预算的固定头名。
// - valueBytes：头值的实际 UTF-8 字节数。
// 返回：名称及值均可容纳时扣除额度。超额不改变预算，不计算可能溢出的和。
func (b *headerBudget) reserve(name string, valueBytes int) bool {
	if b.fields == 0 || len(name) > b.bytes || valueBytes > b.bytes-len(name) {
		return false
	}
	b.fields--
	b.bytes -= len(name) + valueBytes
	return true
}

// NewHeaderPolicy 业务作用：在接收原文前固定路由预算、模式白名单和来源身份规则。
// 参数说明：
// - config：业务声明的路由预算、默认和允许模式及来源身份策略。
// 返回：可独立复用的规则。预算非正、模式未知、默认模式不在白名单或身份策略非法时拒绝。
func NewHeaderPolicy(config HeaderConfig) (*HeaderPolicy, error) {
	if config.MaxHeaders <= 0 || config.MaxHeaderBytes <= 0 || config.SourceIdentity > SourceIdentityRequired {
		return nil, ErrHeaderConfig
	}
	policy := &HeaderPolicy{
		maxHeaders:     config.MaxHeaders,
		maxHeaderBytes: config.MaxHeaderBytes,
		defaultMode:    config.DefaultMode,
		sourceIdentity: config.SourceIdentity,
	}
	for _, mode := range config.AllowedModes {
		if mode > proto.BitpackTlv {
			return nil, ErrHeaderConfig
		}
		policy.allowedModes[mode] = true
	}
	if config.DefaultMode > proto.BitpackTlv || !policy.allowedModes[config.DefaultMode] {
		return nil, ErrHeaderConfig
	}
	return policy, nil
}

// PushRoute 描述 socket 投递路由，多值保留原始顺序和重复项。
// 可选文本的空串表示缺失，解析后的 SourceIncarnation 是整个 u128 范围内的标准十进制数。
type PushRoute struct {
	Events            []string
	Routers           []string
	UIDs              []string
	ExcludeUIDs       []string
	TargetNodes       []string
	Group             string
	FromUID           string
	FromClient        string
	SourceNode        string
	SourceIncarnation string
	SinkID            string
	MessageMode       proto.Mode
}

// hasTarget 业务作用：确认路线明确指定了至少一类本地投递目标，防止扩大为隐式广播。
// 参数说明: 无。
// 返回：用户、群组或端点至少指定一类时为 true。逻辑节点过滤不单独构成投递目标。
func (r PushRoute) hasTarget() bool {
	return r.Group != "" || len(r.UIDs) != 0 || len(r.Routers) != 0
}

// Parse 业务作用：按数据面协议解释 socket 路由元数据，阻止无目标或含歧义的记录进入投递。
// 参数说明：
// - headers：Kafka 记录保留顺序和重复项的头列表。
// 返回：独立的路由数据。字段、容量或来源策略不匹配时返回空路由及脱敏错误。
func (p *HeaderPolicy) Parse(headers []nafka.Header) (PushRoute, error) {
	if p == nil || p.maxHeaders == 0 {
		return PushRoute{}, ErrHeaderConfig
	}
	route := PushRoute{MessageMode: p.defaultMode}
	var incarnation, layout, mode string
	budget := headerBudget{
		fields: p.maxHeaders,
		bytes:  p.maxHeaderBytes,
	}
	for _, header := range headers {
		if !strings.HasPrefix(header.Name, "X-Nasa-WS-") {
			continue
		}
		// 在解析和扩展列表前核对名称与值的合计，避免单条记录突破路由元数据预算。
		if !budget.reserve(header.Name, len(header.Value)) {
			return PushRoute{}, ErrHeaderLimit
		}
		value := string(header.Value)
		if !validHeaderValue(value) {
			return PushRoute{}, ErrHeader
		}
		var single *string
		switch header.Name {
		case HeaderEvent:
			route.Events = append(route.Events, value)
		case HeaderRouter:
			route.Routers = append(route.Routers, value)
		case HeaderUID:
			route.UIDs = append(route.UIDs, value)
		case HeaderExcludeUID:
			route.ExcludeUIDs = append(route.ExcludeUIDs, value)
		case HeaderTargetNode:
			route.TargetNodes = append(route.TargetNodes, value)
		case HeaderGroup:
			single = &route.Group
		case HeaderFromUID:
			single = &route.FromUID
		case HeaderFromClient:
			single = &route.FromClient
		case HeaderSourceNode:
			single = &route.SourceNode
		case HeaderSourceIncarnation:
			single = &incarnation
		case HeaderSinkID:
			single = &route.SinkID
		case HeaderMessageMode:
			single = &mode
		case HeaderPayloadLayout:
			single = &layout
		default:
			return PushRoute{}, ErrHeader
		}
		if single != nil {
			// 单值字段出现两次即失去权威，不能用最后一个组、节点或模式覆盖第一个。
			if *single != "" {
				return PushRoute{}, ErrHeader
			}
			*single = value
		}
	}
	// 只有显式客户端事件和本地目标才允许投递，缺失条件不能扩大为全量广播。
	if len(route.Events) == 0 || !route.hasTarget() || layout != "" && layout != PayloadLayoutRaw {
		return PushRoute{}, ErrHeader
	}
	if mode != "" {
		var ok bool
		route.MessageMode, ok = parseMessageMode(mode)
		if !ok || !p.allowsMode(route.MessageMode) {
			return PushRoute{}, ErrHeader
		}
	}
	var err error
	route.SourceIncarnation, err = p.normalizeIdentity(route.SourceNode, incarnation)
	if err != nil {
		return PushRoute{}, err
	}
	return route, nil
}

// normalizeIdentity 业务作用：保证出站和入站规则按同一来源身份限制核对成对字段和完整代际范围。
// 参数说明：
// - node：声明的来源逻辑节点。
// - incarnation：声明的来源代际文本。
// 返回：可用代际的标准十进制数，允许缺省时为空，超出入口身份边界时返回 ErrHeader。
func (p *HeaderPolicy) normalizeIdentity(node, incarnation string) (string, error) {
	hasSource := node != ""
	// 只有成对的来源身份才可用于后续代际判断，业务入口禁止借用集群转发身份。
	if hasSource != (incarnation != "") || hasSource && p.sourceIdentity == SourceIdentityForbidden ||
		!hasSource && p.sourceIdentity == SourceIdentityRequired {
		return "", ErrHeader
	}
	if !hasSource {
		return "", nil
	}
	normalized, ok := parseSourceIncarnation(incarnation)
	if !ok {
		return "", ErrHeader
	}
	return normalized, nil
}

// allowsMode 业务作用：保护数据面只使用支持且由宿主显式允许的信封模式。
// 参数说明：
// - mode：待检查的最终消息模式。
// 返回：模式存在且处于白名单中时为 true。
func (p *HeaderPolicy) allowsMode(mode proto.Mode) bool {
	return int(mode) < len(p.allowedModes) && p.allowedModes[mode]
}

// validHeaderValue 业务作用：确保收发使用可无歧义解释的 UTF-8 路由值。
// 参数说明：
// - value：待校验的名称或目标文本。
// 返回：非空且无控制字符的有效 UTF-8 为 true，保留业务文本原样。
func validHeaderValue(value string) bool {
	return value != "" && utf8.ValidString(value) && !strings.ContainsFunc(value, unicode.IsControl)
}

// parseMessageMode 业务作用：解释记录中的固定模式名称，保留现有发送端大小写兼容。
// 参数说明：
// - value：从原路由头取得的模式名。
// 返回：可以用于变长消息的模式及 true，未知名称或其它模式返回 false。
func parseMessageMode(value string) (proto.Mode, bool) {
	for mode, name := range messageModeNames {
		if len(value) == len(name) && strings.EqualFold(value, name) {
			return proto.Mode(mode), true
		}
	}
	return 0, false
}

// parseSourceIncarnation 业务作用：核对跨节点来源的非零十进制代际，保持完整范围以供后续 fencing。
// 参数说明：
// - value：已核对为文本的来源代际。
// 返回：u128 范围内的标准十进制数字及 true，非法时无可用代际。
func parseSourceIncarnation(value string) (string, bool) {
	const max = "340282366920938463463374607431768211455"
	value = strings.TrimPrefix(value, "+")
	for index := 0; index < len(value); index++ {
		if value[index] < '0' || value[index] > '9' {
			return "", false
		}
	}
	value = strings.TrimLeft(value, "0")
	if value == "" || len(value) > len(max) || len(value) == len(max) && value > max {
		return "", false
	}
	return value, true
}

// ConsumerRoute 业务作用：在指定 Kafka 数据主题上把有效原文路由与正文交给宿主。
// 参数说明：
// - topic：接收 NAWS_PUSH 原文的实际主题。
// - handle：接收已校验路由的宿主回调，负责来源授权和实际目标交付。
// 返回：可注册到原文消费组的路由。无效路由或 Kafka null 走原组的无效记录策略，空正文仍可交付。
func (p *HeaderPolicy) ConsumerRoute(topic string, handle func(context.Context, PushRoute, nafka.ConsumerRecord) error) (nafka.ConsumerRoute, error) {
	if p == nil || p.maxHeaders == 0 || handle == nil {
		return nafka.ConsumerRoute{}, ErrHeaderConfig
	}
	return nafka.NewPassthroughConsumerRoute(topic, PushEvent, func(ctx context.Context, record nafka.ConsumerRecord) error {
		route, err := p.Parse(record.Headers)
		// Kafka null 表示删除标记，只有存在正文的记录可以交给长连接数据面。
		if err != nil || record.Value == nil {
			return nafka.ErrPassthroughInvalid
		}
		return handle(ctx, route, record)
	})
}
