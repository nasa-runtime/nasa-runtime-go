// Package naws_proto 提供长连接内置消息、认证控制与集群事件的编解码。
// 支持 JsonBytes、VarintTlv 和 BitpackTlv；FastFixed 标识可识别，但编解码不受支持。
// 字段 tag、模式 ordinal、整数宽度及缺失与空值构成线协议，不能由结构体声明顺序替代。
// 本包不建立连接或授予业务权限；输入容量、认证和网络帧边界由宿主或 naws 管理。
package naws_proto
