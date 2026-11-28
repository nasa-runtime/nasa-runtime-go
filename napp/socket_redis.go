package napp

import (
	"context"
	"errors"
	"slices"
	"strings"

	"nasa/naws"
)

// ErrSocketRedisHealth 表示应用运行期间已失去长连接 Redis 健康监督任务。
var ErrSocketRedisHealth = errors.New("napp: socket Redis health monitor exited")

// SocketRedisServerOptions 声明通过原 Redis 来源广播的应用长连接节点。
type SocketRedisServerOptions struct {
	Name           string                   // 长连接组件名称，省略时使用 ws。
	Dependencies   []string                 // 除 Redis 来源外长连接依赖的其它组件。
	RedisComponent string                   // Redis 来源组件名称，省略时使用 redis。
	Source         string                   // 确切选用的应用 Redis 来源。
	Node           string                   // 该集群节点的稳定逻辑名称。
	Builder        *naws.ServerBuilder      // 已声明端点和鉴权的宿主配置。
	Incarnation    naws.Incarnation         // 当前逻辑节点已经取得的代际。
	Notifier       naws.RedisNotifierConfig // 独立读写队列及所有参与节点共用的明确 StreamKey。
}

type managedSocketRedis struct {
	options  SocketRedisServerOptions
	sources  Handle[RedisSources]
	notifier *naws.RedisNotifier
}

// NewSocketRedisServerComponent 业务作用：让应用管理同一命名 Redis 广播源与挂起的长连接监听。
// 参数说明：
// - options：已授权的 Redis 直接依赖、节点代际、广播流及监听配置。
// 返回：未启动组件，配置空缺或已有集群配置时拒绝，不访问网络。
func NewSocketRedisServerComponent(options SocketRedisServerOptions) (Component, error) {
	if options.RedisComponent == "" {
		options.RedisComponent = "redis"
	}
	if options.Builder == nil || options.Builder.HasCluster() || !validResourceName(options.RedisComponent) || !validResourceName(options.Source) {
		return Component{}, ErrResourceInvalid
	}
	for _, identity := range []string{options.Node, options.Notifier.StreamKey} {
		if identity == "" || len(identity) > 256 || strings.TrimSpace(identity) != identity {
			return Component{}, ErrResourceInvalid
		}
	}
	if _, err := naws.ParseIncarnation(options.Incarnation.String()); err != nil {
		return Component{}, err
	}
	builder := *options.Builder
	options.Builder = &builder
	dependencies := slices.Clone(options.Dependencies)
	if !slices.Contains(dependencies, options.RedisComponent) {
		dependencies = append(dependencies, options.RedisComponent)
	}
	owner := &socketServerOwner{
		cluster:     &managedSocketRedis{options: options},
		healthError: ErrSocketRedisHealth,
	}
	return owner.component(options.Name, dependencies)
}

// prepare 业务作用：在原作用域内取得带精确类型的 Redis 来源资源句柄。
// 参数说明：
// - scope：原长连接组件的准备作用域。
// 返回：查询直接依赖的原资源结果，不获取未登记或错误类型的连接。
func (r *managedSocketRedis) prepare(scope *Scope) error {
	sources, err := Lookup[RedisSources](scope, r.options.RedisComponent, RedisSourcesResource)
	if err == nil {
		r.sources = sources
	}
	return err
}

// start 业务作用：在相同命名 Redis 来源准备广播收发并保留挂起监听。
// 参数说明：
// - ctx：源借用、端口绑定和广播起始游标共同使用的原启动期限。
// 返回：准备好的监听或失败原因。原通知器停止前由应用保留已经借用的来源。
func (r *managedSocketRedis) start(ctx context.Context) (socketServerBinding, error) {
	err := r.sources.Use(ctx, func(sources RedisSources) error {
		owner, ok := sources.(*redisSourcesOwner)
		if !ok {
			// 只有原命名组件可以授予长连接持续使用真实客户端的权威。
			return ErrRedisSource
		}
		binding, exists := owner.options.Sources[r.options.Source]
		if !exists {
			// 缺失来源时停止装配，避免通过其它 Redis 客户端发布到错误流。
			return ErrRedisSource
		}
		var err error
		r.notifier, err = naws.NewRedisNotifier(binding.Client, r.options.Notifier)
		return err
	})
	if err != nil {
		return socketServerBinding{}, err
	}
	builder := *r.options.Builder
	server, err := builder.Cluster(r.options.Node, r.notifier).
		ClusterIncarnation(r.options.Incarnation).
		Build()
	if err != nil {
		return socketServerBinding{}, err
	}
	running, err := server.PrepareSuspended(ctx)
	return socketServerBinding{running: running}, err
}

// healthy 业务作用：观察该长连接使用的原 Redis 广播读写任务。
// 参数说明: 无。
// 返回：原 Stream 读写两侧都有实际成功证据时为 true。
func (r *managedSocketRedis) healthy() bool {
	return r.notifier.Healthy()
}
