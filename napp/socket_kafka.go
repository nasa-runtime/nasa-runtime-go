package napp

import (
	"context"
	"errors"
	"maps"
	"slices"

	"nasa/naws"
	wskafka "nasa/naws/kafka"
)

// ErrSocketKafkaSource 表示指定的应用 Kafka 来源未委托长连接消费权。
var ErrSocketKafkaSource = errors.New("napp: socket Kafka source does not grant exclusive consumer ownership")

// ErrSocketKafkaHealth 表示应用运行期间已失去长连接 Kafka 健康监督任务。
var ErrSocketKafkaHealth = errors.New("napp: socket Kafka health monitor exited")

// SocketKafkaServerOptions 声明一个通过命名应用来源运行的长连接节点。
type SocketKafkaServerOptions struct {
	Name           string                  // 长连接组件名称，省略时使用 ws。
	Dependencies   []string                // 除 Kafka 来源外，长连接需要等待的其它依赖。
	KafkaComponent string                  // Kafka 来源组件名称，省略时使用 kafka。
	Source         string                  // 必须已声明并委托消费权的确切 Kafka 来源。
	Builder        *naws.ServerBuilder     // 长连接传输、鉴权与端点装配，集群由原 Kafka 运行体提供。
	Incarnation    naws.Incarnation        // 该逻辑节点已取得的代际。
	Runtime        wskafka.RuntimeConfig   // 控制、数据、死信的独立通道及运行边界。
	Contract       wskafka.TopicContract   // 绑定的主题拓扑、容量和管理许可。
	Sinks          map[string]*naws.Sender // 可选的本地路由选择范围。
}

type managedSocketKafka struct {
	options SocketKafkaServerOptions
	sources Handle[KafkaSources]
	runtime *wskafka.Runtime
}

// NewSocketKafkaServerComponent 业务作用：将实际 Kafka 双平面和长连接接流纳入同一应用生命周期。
// 参数说明：
// - options：监听业务规则、明确委托的 Kafka 来源、节点代际及双平面合同。
// 返回：未启动组件。缺少来源、非法代际或已声明其它集群时拒绝，没有网络副作用。
func NewSocketKafkaServerComponent(options SocketKafkaServerOptions) (Component, error) {
	if options.KafkaComponent == "" {
		options.KafkaComponent = "kafka"
	}
	if options.Builder == nil || options.Builder.HasCluster() || !validResourceName(options.KafkaComponent) || !validResourceName(options.Source) {
		return Component{}, ErrResourceInvalid
	}
	if _, err := naws.ParseIncarnation(options.Incarnation.String()); err != nil {
		return Component{}, err
	}
	builder := *options.Builder
	options.Builder = &builder
	options.Runtime.Header.AllowedModes = slices.Clone(options.Runtime.Header.AllowedModes)
	options.Contract.DeadLetters = slices.Clone(options.Contract.DeadLetters)
	options.Sinks = maps.Clone(options.Sinks)
	dependencies := slices.Clone(options.Dependencies)
	if !slices.Contains(dependencies, options.KafkaComponent) {
		dependencies = append(dependencies, options.KafkaComponent)
	}
	owner := &socketServerOwner{
		cluster:     &managedSocketKafka{options: options},
		healthError: ErrSocketKafkaHealth,
	}
	return owner.component(options.Name, dependencies)
}

// prepare 业务作用：在原作用域查找确切的 Kafka 来源所有者，仅保留受管句柄。
// 参数说明：
// - scope：长连接组件的准备作用域，用来核对直接依赖。
// 返回：绑定确切资源类型时成功；没有登记、依赖不匹配或原来源退役时拒绝。
func (k *managedSocketKafka) prepare(scope *Scope) error {
	sources, err := Lookup[KafkaSources](scope, k.options.KafkaComponent, KafkaSourcesResource)
	if err == nil {
		k.sources = sources
	}
	return err
}

// start 业务作用：将命名来源的控制权交给长连接双平面，完整准备后返回尚未开放的监听。
// 参数说明：
// - ctx：应用本轮共享的准备和启动取消范围。
// 返回：实际组分配及端口准备结果；已拿到的运行责任保留给同一组件排干。
func (k *managedSocketKafka) start(ctx context.Context) (socketServerBinding, error) {
	err := k.sources.Use(ctx, func(resources KafkaSources) error {
		managed, ok := resources.(*managedKafkaSources)
		if !ok {
			// 只接受组件自己的目录能力，第三方业务资源不能授予原客户端的关闭权。
			return ErrSocketKafkaSource
		}
		if _, allowed := managed.dedicated[k.options.Source]; !allowed {
			// 未明确关闭普通受管组时不能移交原来源，避免两个组件同时控制消费或停机。
			return ErrSocketKafkaSource
		}
		source, err := managed.directory.ClaimSource(k.options.Source)
		if err != nil {
			return err
		}
		// 取得同一客户端后才启动协议。装配失败时，原目录仍承担实际来源收尾。
		k.runtime, err = wskafka.NewRuntimeFromSource(source, k.options.Runtime, k.options.Contract)
		return err
	})
	if err != nil {
		return socketServerBinding{}, err
	}
	running, err := k.runtime.PrepareSuspended(ctx, k.options.Builder, k.options.Incarnation, k.options.Sinks)
	return socketServerBinding{
		running:  running,
		activate: k.runtime.Activate,
		drain:    k.drain,
	}, err
}

// healthy 业务作用：读取该监听绑定的 Kafka 双平面健康结论。
// 参数说明: 无。
// 返回：当前运行体及两个原消费组证据都有效时为 true。
func (k *managedSocketKafka) healthy() bool {
	return k.runtime.Healthy()
}

// drain 业务作用：处理在物理监听交付前已经取得 Kafka 来源的启动失败。
// 参数说明: 无。
// 返回：无返回值。继续等待原来源及相关任务退出，调用超时不释放真实责任。
func (k *managedSocketKafka) drain() {
	// 绑定失败仍要同步撤销实际来源的新操作，观察预算结束后继续持有排干责任。
	if err := k.runtime.Shutdown(context.Background()); err != nil {
		_ = k.runtime.Wait(context.Background())
	}
}
