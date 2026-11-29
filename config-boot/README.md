# config-boot

`nasa/config-boot` 把 `naml.ImportPlanner` 已经校验的远端导入声明与具体 Nacos 文档对应。每一份原文保留其在完整导入顺序中的位置、最终分组和声明格式。

用 `NewNacosImportPlan` 创建有序计划。未声明分组或格式时默认使用 `DEFAULT_GROUP` 和 YAML，也可用 `NacosImportDefaults` 指定源默认值。同一分组中重复的文档身份在访问配置服务前拒绝。

`Fetch` 借用宿主准备好的 `nanacos.ConfigClient`，返回已匹配的原文和摘要。`Match` 可检查从同一配置服务取得的现有配置包。明确的可选缺席保留空位，必需缺席、乱序、多余或格式不一致拒绝整包。宿主按 `ImportIndex` 和 `Format` 使用文档。

在 `naml.FileConfigOptions.RemoteImports` 中使用 `NewNacosImportSource(client, defaults)`，并以 `ImportPolicy.AllowNacos` 授权远端导入。`Prepare` 冻结声明，`Finish` 才用已有客户端读取 Nacos，把原文和服务端 MD5 交给配置加载器。远端文档沿原声明位置与文件和通配组装配。客户端的连接与生命周期由宿主管理。

## 按本地配置启用

`PrepareNacos(ctx, loader)` 从主文件、profile 和已经声明的环境覆盖裁决 `nacos.enabled`。缺省关闭，停用时连接字段与导入内容保留为字面量，`yml.imports` 只能使用宿主授权的本地来源。启用时，连接字段和条目结构严格绑定，至少要有一条远端引用。`nacos.imports` 排在全部 `yml.imports` 前，并共用声明与来源预算。每条 `nacos.imports` 必须明确写出布尔值 `optional`。

启用时先调用返回引导值的 `ValidateConnectionEnabled`，由宿主建立与配置作用域一致的客户端，再用 `NewNacosImportSource(client, boot.ImportDefaults())` 构造读取来源。将它交给同次准备结果的 `FinishRemote`。关闭时直接调用 `Finish`。已知文件证据过期时，完成阶段先拒绝，再决定是否读取远端。

宿主持有已登记的 gRPC 会话时使用 `NewNacosRPCImportSource`。通过订阅已取得完整配置组时，`NacosImportPlan.RemoteDocuments` 可用相同的身份、顺序、格式和缺席规则把原文关联回原声明位置。

[有界配置解析](../naml/README.md) · [Nacos 配置读取](../nanacos/README.md)
