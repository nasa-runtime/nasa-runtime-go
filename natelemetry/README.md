# natelemetry

`nasa/natelemetry` 提供 W3C Trace Context。服务使用同一 `trace-id` 关联入站请求、本次处理和出站调用。每个服务端或客户端跨度拥有自己的 ID，完整追踪标志沿链路传播。

`ParseTraceparent` 只接受版本 `00`，要求两个非零 ID、固定宽度、小写十六进制及四段布局。`TraceContext.Traceparent()` 输出相同格式。合法上游链路用 `Child(RandomSpanID())` 派生子跨度，保留完整标志字节。新链路的采样决定由 `NewRoot(sampled)` 的调用方提供，`Sampled()` 读取标准最低位。

`WithTraceContext` 把追踪身份放入显式 `context.Context`。把该 `context` 传给业务操作和下游调用，`FromContext` 读取当前分支的实际身份。用零值覆盖可停止该分支的传播，父范围的值仍可正常使用。

[Web 路由](../naweb/README.md) 会在业务处理前建立服务端上下文，并在响应头写 `Trace-Id`。有效入站 `traceparent` 产生子跨度，缺失或非法输入产生未采样新根。[HTTP 客户端](../nabase/httpclient/README.md) 从调用 `context` 取得当前跨度，为实际外部 URL 或注册发现请求派生新的客户端跨度。上下文操作仅提供身份与采样标志，不启动后台任务。
