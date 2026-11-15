// Package job 提供RedisJob的冻结来源、共同布局确认、不可变定义、UTC数字Cron、严格JSON载荷、稳定身份及键布局，供显式核对基础合同和准备任务声明。
// 当前不提供调度、执行器、Redis操作、租约或接管；状态值本身不授予执行权或证明任务实际退出。
package job
