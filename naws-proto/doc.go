// Package naws_proto 提供长连接内置消息、认证控制与集群事件的编解码。
// 内置结构支持JsonBytes、VarintTlv及BitpackTlv；独立FixedPlan提供非空primitive的FastFixed布局，内置引用结构仍拒绝该模式。
// 字段 tag、模式 ordinal、整数宽度及缺失与空值构成线协议，不能由结构体声明顺序替代。
// 本包不建立连接或授予业务权限；输入容量、认证和网络帧边界由宿主或 naws 管理。
package naws_proto
