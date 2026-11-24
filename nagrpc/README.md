# nagrpc

`nagrpc` 装配标准生成的 gRPC 服务，统一管理 TCP 端口、激活、健康、消息和并发限制。宿主可以在依赖准备期间先占有端口，完成启动条件后再开放 HTTP/2 和业务调用。

## 绑定与激活

向 `NewServerPlan(cfg, services...)` 提供监听配置与生成代码导出的 `grpc.ServiceDesc`。每个 `Service` 携带该描述和实现其接口的实例。构造时核对服务名、方法路径、实现类型及重复注册，并冻结方法目录。显式设置 `HealthOnly` 可建立仅提供标准健康服务的监听器。

`plan.Bind(ctx)` 占有 TCP 端口，端口 `0` 由操作系统分配。绑定后的 `Snapshot()` 返回实际地址和 `Bound`。`server.Activate(ctx)` 等待监听循环进入接流后才返回成功，同时允许标准健康服务报告 `SERVING`。每个已绑定服务只允许激活一次。当前传输使用明文 HTTP/2，地址由宿主显式选择。

```go
cfg := nagrpc.DefaultServerConfig(netip.MustParseAddrPort("127.0.0.1:9090"))
plan, err := nagrpc.NewServerPlan(cfg, nagrpc.Service{
    Descriptor:     &ordersv1.OrderService_ServiceDesc,
    Implementation: orders,
})
if err != nil {
    return err
}
server, err := plan.Bind(ctx)
if err != nil {
    return err
}
if err := server.Activate(ctx); err != nil {
    _ = server.StopAdmission()
    return err
}
```

## 限制与停机

默认收发消息各为 4 MiB，单连接的并发流和所有连接合计的在途 RPC 均限制为 128。业务单次调用和三种流式调用共享总容量。处理器及其 `defer` 完成后才归还额度。容量用尽返回 `ResourceExhausted`，已关闭的新调用返回 `Unavailable`。

`server.StopAdmission()` 关闭新 RPC、撤销健康资格并启动排干。已经进入的业务继续运行，健康订阅随健康资格撤销退出。默认排干期限为 20 秒，到期后取消传输并关闭仍在握手的 TCP 连接。`server.Wait(ctx)` 等待监听器、RPC 与处理器实际退出。等待取消后可用新的上下文继续等待同一服务。`Snapshot()` 的在途数包含正在退出的处理器，`Forced` 表示排干期限已触发传输取消。
