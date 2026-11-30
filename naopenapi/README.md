# naopenapi

从已审核并冻结的静态路由合同生成排序稳定的 OpenAPI 3.1 JSON。导入 `nasa/naopenapi`。业务显式提供请求与响应 schema、query/header 参数、状态码、媒体类型、流式标记及 Bearer 或请求头凭据要求。生成器不扫描 handler、不猜测 DTO，也不读取文件或网络。

## 显式生成

```go
media := "application/json"
document, err := naopenapi.Generate("Order API", "1.4.0", []naopenapi.RouteContract{
    {
        Method:        "GET",
        Path:          "/orders/{id}",
        OperationID:   "orders.read",
        Produces:      &media,
        SuccessStatus: 200,
        AuthRequired:  true,
        ResponseSchema: &naopenapi.SchemaContract{
            Name:       "Order",
            JSONSchema: `{"type":"object","required":["id"],"properties":{"id":{"type":"string"}}}`,
        },
    },
})
if err != nil {
    return err
}
body, err := document.Bytes()
if err != nil {
    return err
}
_ = body
```

`Generate` 要求宿主已完成实际路由及安全审核。它校验文档合同，不安装路由、认证、授权或请求验证。需要绑定真实静态 HTTP 目录时，使用 [naweb.NewOpenAPIPlan](../naweb/README.md) 并交给原授权 handler；其读取文档时合并原策略快照并返回代次。接入应用生命周期时，[napp](../napp/README.md) 的 `AuthorizationOptions.OpenAPI` 发布最小 `OpenAPIDocuments` 资源，在原 Gate 与真实调用责任下读取。直接生成仍由宿主保证 method/path、身份声明、媒体类型和 DTO 与实际业务一致。不透明动态路由不能靠猜测加入文档。

## 路由与响应合同

- 方法接受 GET、PUT、POST、DELETE、PATCH、HEAD、OPTIONS、TRACE，归一为小写；同 method/path 重复拒绝。
- 路径必须以 `/` 开头，不含 query 或 fragment。整段 `{name}` 转为必填 string 路径参数，名称唯一；不解释正则或通配符的路由器含义。
- operation ID 保留 ASCII 字母数字，其余 Unicode 码点逐一变为下划线；归一后必须非空且全局唯一。
- query/header 参数名称最多 128 字节，使用 HTTP token 字符；query 额外允许方括号。header 同位置名称按 ASCII 大小写无关去重，query 区分大小写。输出参数按位置、名称排序。
- 媒体声明最多 255 字节，使用受限 type/subtype 字符集；首个分号后参数不进入 content 键，且不在本生成器校验范围，实际媒体门禁由 HTTP 层负责。
- 主要成功状态为 200–399，额外响应状态为 100–599且描述非空白，状态不能重复。204、205、304 不允许 schema，额外无体响应还禁止媒体声明；其余 HTTP 状态正文限制由实际服务层负责。
- 请求 schema 必须同时声明 `Consumes`；额外响应 schema 必须声明媒体类型。未提供响应媒体时使用 application/json，缺席 schema 输出空对象，不猜测响应类型。
- `Streaming` 必须显式提供 `Produces`，输出 `x-streaming: true`。该标记不建立流控制、刷新或关闭能力。

每个文档包含标准 `Problem` schema 及四个问题响应组件。路由默认补充 400/500，显式对应响应优先。省略 `Authentication` 时，`AuthRequired` 沿用 Bearer 方案与标准 401/403。声明 `Authentication` 后，空方案表示明确公开，具名方案以 `apiKey` 公布已审核的请求头。可选身份且无后续身份授权要求时增加匿名项。具名方案重复且头名不同时拒绝。身份、授权与业务共同使用一个状态时，文档保留各自的媒体，同一媒体可包含多个 schema。

## Schema 与容量

`SchemaContract` 为稳定组件名及原始 JSON Schema 文本。名称为 1–128 字节 ASCII 字母数字、点、横线或下划线；单份原文最大 1 MiB。JSON 必须为对象或布尔，拒绝非法 UTF-8、孤立 UTF-16 surrogate、非有限数字及尾随正文。对象重复键按后值覆盖，但所有被覆盖节点仍计入工作。同名结构一致才能复用；整数完整保留 64 位范围，与浮点种类区分，等值浮点文本归一比较。

生成器不验证 JSON Schema 关键字、引用目标、DTO 实现或实际请求；不会从 `$ref` 加载外部资源。默认生成受以下整批预算约束：

| 额度 | 默认值 | 硬上限 |
| --- | --- | --- |
| 路由数 | 4096 | 4096 |
| 全部原文 / 完整文档 | 各 16 MiB | 各 64 MiB |
| schema 数，含标准 Problem | 4096 | 16384 |
| 参数总数，含路径参数 | 16384 | 65536 |
| 路由响应总数，含标准补充 | 16384 | 65536 |
| schema 解析节点，含对象键及重复声明 | 65536 | 1048576 |
| schema 深度，根为零 | 64 | 128 |

标题、版本、operation ID 和响应描述各最多 4096 字节，路径最多 8192 字节，方法最多 16 字节。每条路由显式参数最多 256、额外响应最多 500。`GenerateWithLimits` 可明确收紧或调整到硬上限，所有字段须为正；输入、工作与输出额度互不替代。完整 JSON 大小包含转义、标点和重复引用，在分配最终编码前检查；任何失败不返回部分文档。

## 所有权与交付

`Document` 保存独立不可变编码，`Bytes()` 每次返回副本，`Info()` 只读规模；重赋公开句柄、输入声明或返回字节不会改变原文档。默认格式化、JSON 和 slog 不自动展开文档，公开正文需显式调用 `Bytes()`。

纯同步生成器不写日志、不持有宿主资源、不创建任务或关闭入口。宿主在实际文档发布边界记录成功和固定错误类别，避免把业务 schema、默认值或原合同写入日志。单次预算不等于进程内存或总并发上限；宿主应限制同时生成数并管理文档访问权限。

[HTTP 路由](../naweb/README.md) · [应用生命周期](../napp/README.md) · [安全策略](../SECURITY.md)
