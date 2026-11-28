package naws

import (
	"errors"

	proto "nasa/naws-proto"
)

// ErrClusterDataPublisher 表示数据发布器与控制通知器的绑定未获准。
var ErrClusterDataPublisher = errors.New("socket cluster data publisher does not match its control notifier")

// DataPublishOutcome 表示跨节点业务数据的本地生产准入结果。
type DataPublishOutcome uint8

const (
	DataPublishQueued DataPublishOutcome = iota
	DataPublishFull
	DataPublishClosed
	DataPublishRejected
)

// ClusterSource 标识当前有权跨节点发布的逻辑节点及其十进制代际。
type ClusterSource struct {
	Node        string
	Incarnation string
}

// ClusterDataPublisher 为业务数据提供专用发布通道。不能把业务消息回送到控制通知器。
type ClusterDataPublisher interface {
	// MatchesControl 业务作用：核对数据发布器依托的控制实例和来源节点。
	// 参数说明：
	// - notifier：集群实际采用的控制通知器。
	// - node：集群使用的逻辑节点身份。
	// 返回：一致时允许组装数据通道。
	MatchesControl(notifier Notifier, node string) bool
	// PublishClusterData 业务作用：从唯一跨节点数据通道接管业务原文。
	// 参数说明：
	// - source：当前实例及其十进制代际。
	// - message：本次发布期间由业务方保持稳定的正文和路由。
	// - mode：用于最终信封的编码模式。
	// - targetNodes：nil 表示广播，其余须明确指定接收节点。
	// 返回：实际接管或明确的拒绝结论。
	PublishClusterData(source ClusterSource, message *proto.Message, mode proto.Mode, targetNodes []string) DataPublishOutcome
}

type clusterDataBinding struct {
	publisher ClusterDataPublisher
}

// SetDataPublisher 业务作用：在开放业务入口前为集群指定与当前控制实例配对的专用通道。
// 参数说明：
// - publisher：依托同一控制通知器和本节点身份的业务发布器。
// 返回：原集群首次接受这个唯一通道时成功；身份不符、已安装或已停止时拒绝。
func (c *Cluster) SetDataPublisher(publisher ClusterDataPublisher) error {
	if c == nil || publisher == nil || c.shutdown.Load() || !publisher.MatchesControl(c.notifier, c.localNode) {
		return ErrClusterDataPublisher
	}
	// 路由只能选择一个数据通道。并发尝试失败时保留已安装的原通道。
	if !c.dataPublisher.CompareAndSwap(nil, &clusterDataBinding{publisher: publisher}) {
		return ErrClusterDataPublisher
	}
	return nil
}

// ClusterDataPublisher 业务作用：在服务构建时指定与控制通知器成对的业务发布器。
// 参数说明：
// - publisher：负责真实跨节点数据通道的固定发布器。
// 返回：带此装配声明的 builder。Build 核对控制实例和节点身份。
func (b *ServerBuilder) ClusterDataPublisher(publisher ClusterDataPublisher) *ServerBuilder {
	b.dataPublisher = publisher
	return b
}

// publishData 业务作用：通过已选定的数据通道发布一次业务原文并记录实际准入结论。
// 参数说明：
// - publisher：当前集群唯一的数据发布器。
// - msg：宿主已授权跨节点发布的业务消息。
// - mode：对端写入长连接使用的编码模式。
// - targetNodes：可选的明确逻辑节点。
// 返回：无返回值。通道拒绝保留实际分类，业务消息不回退到控制通知器。
func (c *Cluster) publishData(publisher ClusterDataPublisher, msg *proto.Message, mode proto.Mode, targetNodes []string) {
	source := ClusterSource{
		Node:        c.localNode,
		Incarnation: c.incarnationString,
	}
	switch publisher.PublishClusterData(source, msg, mode, targetNodes) {
	case DataPublishFull:
		c.dataFull.Add(1)
	case DataPublishClosed:
		c.dataClosed.Add(1)
	case DataPublishRejected:
		c.dataRejected.Add(1)
	}
}
