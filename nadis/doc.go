// Package nadis 提供 Redis 命令、批次执行、锁、选主和消息操作。
// 分区消费与搜索分别由 partition、search 子包提供；客户端与后台任务由使用方管理。
// 持锁、服务端 fencing 和业务幂等是不同合同，调用方需要保留未知结果并按协议处理。
package nadis
