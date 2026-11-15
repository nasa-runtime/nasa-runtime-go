package job

import (
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"

	"github.com/redis/go-redis/v9"
)

const (
	MaxSources        = 64
	MaxSourceInFlight = 1024
)

var (
	ErrSource     = errors.New("nadis/job: source declaration rejected")
	ErrSourceBusy = errors.New("nadis/job: source operation capacity exhausted")
)

var sourceSequence atomic.Uint64

type SourceConfig struct {
	Qualifier   string
	Client      redis.UniversalClient
	MaxInFlight int
}

type Sources struct {
	state *sourcesState
}

type sourcesState struct {
	byQualifier map[string]*sourceState
}

type Source struct {
	state *sourceState
}

type sourceState struct {
	qualifier string
	client    *redis.Client
	slots     chan struct{}
	id        uint64
}

// NewSources 业务作用：一次冻结语言无关source身份与真实借用客户端，后续布局只能从登记来源取得连接与操作容量。
// 参数说明：
// - configs：1至64项来源；当前只接纳非空*redis.Client，禁止命令重试，要求正I/O超时与ContextTimeoutEnabled。MaxInFlight零使用32，正值最多1024。
// 返回：整批合法且规范来源不重复时返回登记表；构造无网络动作，不拥有或关闭客户端，调用方须保持客户端与Options、Hooks稳定并等待所有借用调用真实返回。
func NewSources(configs []SourceConfig) (*Sources, error) {
	if len(configs) == 0 || len(configs) > MaxSources {
		return nil, ErrSource
	}
	byQualifier := make(map[string]*sourceState, len(configs))
	for _, config := range configs {
		qualifier, err := NormalizeName(config.Qualifier)
		client, ok := config.Client.(*redis.Client)
		if err != nil || strings.Contains(qualifier, ":") || !ok || client == nil {
			return nil, ErrSource
		}
		if _, exists := byQualifier[qualifier]; exists {
			return nil, ErrSource
		}
		limit := config.MaxInFlight
		if limit == 0 {
			limit = 32
		}
		if limit < 0 || limit > MaxSourceInFlight || !boundedSourceClient(client) {
			return nil, ErrSource
		}
		byQualifier[qualifier] = &sourceState{
			qualifier: qualifier,
			client:    client,
			slots:     make(chan struct{}, limit),
			id:        sourceSequence.Add(1),
		}
	}
	return &Sources{
		state: &sourcesState{
			byQualifier: byQualifier,
		},
	}, nil
}

// boundedSourceClient 业务作用：核对当前借用客户端的有界I/O与禁重发前提，避免本地操作期限或未知结局被隐藏重试改变。
// 参数说明：
// - client：来源中固定的非空直接客户端。
// 返回：命令重试关闭、上下文超时启用且连接、读取、写入、池等待均有正期限时true；不连接或修改选项。
func boundedSourceClient(client *redis.Client) bool {
	options := client.Options()
	return options.MaxRetries == 0 && options.ContextTimeoutEnabled && options.DialTimeout > 0 &&
		options.ReadTimeout > 0 && options.WriteTimeout > 0 && options.PoolTimeout > 0
}

// Source 业务作用：从原冻结登记表取得精确来源引用，未知source不能回退到另一个客户端。
// 参数说明：
// - qualifier：已规范的source身份，不裁剪或推断默认值。
// 返回：绑定原客户端与共享操作容量的引用；零登记表或未知来源固定拒绝，不返回客户端指针。
func (s *Sources) Source(qualifier string) (*Source, error) {
	if s == nil || s.state == nil {
		return nil, ErrSource
	}
	state := s.state.byQualifier[qualifier]
	if state == nil {
		return nil, ErrSource
	}
	return &Source{
		state: state,
	}, nil
}

// String 业务作用：登记表默认展示不展开source身份、地址或客户端配置。
// 参数说明: 无。
// 返回：固定摘要。
func (s Sources) String() string {
	return "job.Sources"
}

// GoString 业务作用：详细格式化保持来源登记材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (s Sources) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构日志不隐式读取来源地址或连接凭据。
// 参数说明: 无。
// 返回：固定摘要。
func (s Sources) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// String 业务作用：来源引用默认展示不展开身份或客户端。
// 参数说明: 无。
// 返回：固定摘要。
func (s Source) String() string {
	return "job.Source"
}

// GoString 业务作用：详细格式化同样不展开原来源材料。
// 参数说明: 无。
// 返回：固定摘要。
func (s Source) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构日志不隐式暴露来源或连接配置。
// 参数说明: 无。
// 返回：固定摘要。
func (s Source) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
