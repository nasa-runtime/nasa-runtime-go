# natelemetry

`nasa/natelemetry` 提供 W3C Trace Context。服务使用同一 `trace-id` 关联入站请求、本次处理和出站调用。每个服务端或客户端跨度拥有自己的 ID，完整追踪标志沿链路传播。

`ParseTraceparent` 只接受版本 `00`，要求两个非零 ID、固定宽度、小写十六进制及四段布局。`TraceContext.Traceparent()` 输出相同格式。合法上游链路用 `Child(RandomSpanID())` 派生子跨度，保留完整标志字节。新链路的采样决定由 `NewRoot(sampled)` 的调用方提供，`Sampled()` 读取标准最低位。

`WithTraceContext` 把追踪身份放入显式 `context.Context`。把该 `context` 传给业务操作和下游调用，`FromContext` 读取当前分支的实际身份。用零值覆盖可停止该分支的传播，父范围的值仍可正常使用。

`WithSpanRecorder` 将应用记录器绑定在同一 `context`。Web 和 HTTP 客户端使用该记录器生成实际跨度，同一个跨度身份同时用于传播与导出。宿主通过 `SpanRecorderFromContext` 读取当前分支的记录权，并可用零值覆盖来清除该分支的记录入口。

[Web 路由](../naweb/README.md) 会在业务处理前建立服务端上下文，并在响应头写 `Trace-Id`。有效入站 `traceparent` 产生子跨度，缺失或非法输入产生未采样新根。[HTTP 客户端](../nabase/httpclient/README.md) 从调用 `context` 取得当前跨度，为实际外部 URL 或注册发现请求派生新的客户端跨度。上下文操作仅提供身份与采样标志，不启动后台任务。

## 有界跨度导出

宿主调用 `StartSpanExporter` 配置同步 `SpanSink`、正队列容量和 0 到 1 的根采样率。`Recorder()` 交付可共享的只写入口。`Start` 继承父跨度的完整追踪标志，`StartRoot` 根据冻结采样率决定新根。用 `Span.Context()` 传播本次跨度，在实际业务结束时 `Finish(status)`，并用 `defer span.Finish(0)` 覆盖取消和提前返回。重复完成不产生另一条跨度。0 表示尚无 HTTP 状态码。

同一导出任务最多按 128 条及独立的 200 毫秒周期提交一批，尾批随停机排干。队列单独限制排队条数，排队加在途批次的文字合计最多 64 MiB。单条内容最多 8192 字节。调用方为属性和跨度名提供低基数、脱敏的数据。队列满或已停止时立即返回丢弃结局，未采样跨度只传播身份。`Snapshot()` 交付未决、确认与丢弃的独立计数。提交失败计为本批丢弃，每批只提交一次。

`Close(ctx)` 撤销新增后等待真实尾批和提交任务退出。`Abort()` 向同步提交范围发出取消并停止接纳。即使调用方不再等待，尚未实际退出的 Sink 仍由原任务持有，随后可用 `Wait(ctx)` 继续观察。宿主在真实退出后才释放 Sink 的连接等依赖。Sink 出现 panic 或 Goexit 时，导出任务在其实际栈退回后关闭入口、结算未决工作并返回固定错误。

## OTLP/HTTP Collector

`NewOTLPHTTPSpanSink` 接收完整的 http(s) Collector URL，例如 `https://collector.example/v1/traces`，以及宿主拥有的 `http.RoundTripper`。`OTLPHTTPConfig.Encoding` 缺省使用 `OTLPJSON`，也可指定 `OTLPProtobuf`。两种格式都传输固定的 `service.name`、`service.instance.id`、可选部署属性与 `nasa` instrumentation scope。Collector 与 TLS 信任由宿主配置。

把返回的 Sink 交给 `StartSpanExporter`。单批执行一次定向 POST，最多使用五秒及原任务期限中较短的预算。Collector 的 2xx 计为 HTTP 确认，其它状态、重定向或传输失败计为本批丢弃。计数反映 HTTP 交付结果。宿主等待导出任务真正结束后再退役传输。

指标采用 `NewOTLPHTTPMetricSink`，端点可设为 `https://collector.example/v1/metrics`。将 `nametrics-core` 提供的受检 `Snapshot` 及 `OTLPMetricTimes` 交给 Sink 进行一次同步发送。导出使用该快照自己的说明、单位、标签及分桶。计数器和直方图使用累计起点，gauge 使用实际快照时刻。超过有符号 64 位的计数器按 OTLP 的 double 表达，其余整数保留精确值。空快照不会发出请求。
