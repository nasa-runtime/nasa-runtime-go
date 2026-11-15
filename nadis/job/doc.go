// Package job 提供RedisJob的封闭状态、稳定运行身份和固定键布局，供显式读取持久记录及定位同slot索引。
// 当前不提供调度、执行器、Redis操作、租约或接管；状态值本身不授予执行权或证明任务实际退出。
package job
