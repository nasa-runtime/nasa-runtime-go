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

Consumes 在 handler 前以字符串前缀检查 Content-Type，不是完整媒体类型语法解析或 JSON schema 校验。Produces 只控制响应头，不自动序列化业务结果。宿主仍需限制请求体、校验参数、认证身份、授权对象和处理错误。

没有 Rust 的路由宏、自动 OpenAPI、加密策略链或统一认证 provider。Registry 是显式收集器，不能自动发现散落的 controller，也不保证完整的冲突审计。

## 生命周期与观测

无独立配置加载器、监听器或 Shutdown；HTTP 的 read/write/idle 期限、TLS、请求排干、健康端点和日志由宿主管理。接入 napp 时，listener 可在 Prepare 绑定，业务必须等待共享准入；Ready 返回仅是状态观察，实际受理仍需 Gate 或具有等价责任追踪的入口。

[运行示例](../docs/quickstart.md) · [部署](../docs/deployment.md)
