// Package job 提供RedisJob的不可变定义、UTC数字Cron、严格JSON载荷、封闭状态、稳定身份、能力快照摘要与键布局，供显式准备声明及定位同slot索引。
// 当前不提供调度、执行器、Redis操作、租约或接管；状态值本身不授予执行权或证明任务实际退出。
package job
