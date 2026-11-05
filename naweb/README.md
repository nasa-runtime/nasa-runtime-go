# naweb

为 `net/http` 和 chi 提供显式路由收集与媒体类型包装。导入 `nasa/naweb`，宿主创建 router 和 HTTP server。

## 接入与配置

`Get(path, handler, options...)` 和 `Post` 构造 Route；`Register(router, routes...)` 安装。需要分阶段收集时用 `NewRegistry().Add(...)`，最后 `Mount(router)`。其它 HTTP 方法可直接构造 `Route`，不需要假设存在同名快捷函数。

`WithProduces` 设置响应媒体类型，`WithConsumes` 设置请求媒体类型约束；Post 默认要求 application/json。路径不以 `/` 开始或快捷构造器的 handler 为 nil 时会 panic，应在启动期间完成路由装配。

```go
router := chi.NewRouter()
naweb.Register(router, naweb.Get("/healthz", healthHandler,
    naweb.WithProduces("application/json"),
))
```

## 执行与安全边界

Consumes 在 handler 前使用 `mime.ParseMediaType` 解析 Content-Type，并精确匹配类型与子类型；`application/json-invalid` 或 `application/problem+json` 不等于 `application/json`。声明中的参数必须存在并匹配，charset 值忽略大小写，其它参数值精确比较；未声明的合法参数可以附加。请求必须恰好有一个 Content-Type 值，最多 4096 字节；缺失、多个值、非法语法或不匹配返回 415。此校验不解析请求正文，也不验证 JSON schema。

`ConsumesMiddleware` 在装配时编译最多 4096 字节的具体媒体类型，非法声明或通配类型会 panic；`TryConsumesMiddleware` 返回 `ErrInvalidMediaType` 供宿主显式处理。两者都拒绝空处理者。Produces 只控制响应头，不自动序列化业务结果。宿主仍需限制请求体、校验参数、认证身份、授权对象和处理错误。

没有 Rust 的路由宏、自动 OpenAPI、加密策略链或统一认证 provider。Registry 是显式收集器，不能自动发现散落的 controller，也不保证完整的冲突审计。

## 生命周期与观测

无独立配置加载器、监听器或 Shutdown；HTTP 的 read/write/idle 期限、TLS、请求排干、健康端点和日志由宿主管理。接入 napp 时，listener 可在 Prepare 绑定，业务必须等待共享准入；Ready 返回仅是状态观察，实际受理仍需 Gate 或具有等价责任追踪的入口。

媒体策略通过 `nalog.For("naweb")` 记录生效准备 INFO、非法配置或空处理者 ERROR、有限请求拒绝 WARN 和后续媒体类型受理 INFO。事件使用 owner_id、有限原因和抑制数，不记录请求路径、原始头、媒体参数或正文；受理事件只表示媒体校验通过。拒绝响应先于日志输出，日志返回之前 handler 调用仍未结束。每个固定策略只有五类请求故障状态，不按请求 key 建历史表。

[运行示例](../docs/quickstart.md) · [部署](../docs/deployment.md)
