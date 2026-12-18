# 应用托管分区

需要应用统一接流、健康监督和逆序关闭时，用 `NewPartitionComponent(options)` 创建组件并传给 `napp.New`。运行期动态创建独立执行域请直接使用 [napart](../napart/README.md)。计划在创建组件时复制，实际 worker 在每个应用自己的 Prepare 阶段启动。

`ParsePartitionOptions` 接收下例的分区配置节。单个默认域也可直接提供扁平字段。命名方式必须声明默认域，省略 default_runner 时选择 default。代码计划和配置计划可在创建组件前合并到 Runners，重名会被拒绝。

```yaml
default_runner: orders
runners:
  orders:
    partitions: 4
    queue_capacity_per_type: 128
    global_inflight: 1024
    max_type_states: 256
    frozen_evidence_capacity: 16
    shutdown_timeout_ms: 2000
    critical: true
    force_on_timeout: true
```

分区数向上取二次幂，最大 65536。类型状态数至少等于分区数。容量均为正且不超过 1048576。兼容 queue_capacity 和 max_lanes，两者不能和对应的新名称同时填写。调度依靠共享就绪队列，未定义的调度参数会被拒绝。每个执行域占一个应用就绪名额。

依赖组件声明 `Dependencies: []string{napp.PartitionResource}`，在 Prepare 内调用 `napp.Lookup[*napp.PartitionRuntime](scope, napp.PartitionResource, napp.PartitionResource)`。在资源句柄的 Use 回调内用 `runtime.Runner("")` 获取本代默认句柄，按名称选择其他执行域。提交经过应用共享准入，未就绪及摘流后都会拒绝。Report 和 TypedSnapshot 提供执行域身份、容量、分担及失败记录。

关键域异常关闭会触发应用停机，非关键域仅撤回自己的就绪证据。默认先无损排干两秒，超时后允许按同一时长请求协作取消，均受外层期限约束。设置 force_on_timeout 为 false 可禁止取消。未实际退出时保留依赖，等待后续 Shutdown。
