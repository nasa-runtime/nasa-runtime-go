// Package nadis 提供 Redis 命令、批次执行、锁、选主和消息操作。
// 分区消费、搜索与持久任务分别由 partition、search 和 job 子包提供。
// job 支持普通任务和定向 Fanout，以持久回执、租约和索引接续工作；宿主提供客户端、定义和运行节点接线。
// 持锁、服务端 fencing 和业务幂等是不同合同，调用方需要保留未知结果并按协议处理。
package nadis
