# config-boot

`nasa/config-boot` 把 `naml.ImportPlanner` 已经校验的远端导入声明与具体 Nacos 文档对应。每一份原文保留其在完整导入顺序中的位置、最终分组和声明格式。

用 `NewNacosImportPlan` 创建有序计划。未声明分组或格式时默认使用 `DEFAULT_GROUP` 和 YAML，也可用 `NacosImportDefaults` 指定源默认值。同一分组中重复的文档身份在访问配置服务前拒绝。

`Fetch` 借用宿主准备好的 `nanacos.ConfigClient`，返回已匹配的原文和摘要。`Match` 可检查从同一配置服务取得的现有配置包。明确的可选缺席保留空位，必需缺席、乱序、多余或格式不一致拒绝整包。宿主按 `ImportIndex` 和 `Format` 使用文档。

在 `naml.FileConfigOptions.RemoteImports` 中使用 `NewNacosImportSource(client, defaults)`，并以 `ImportPolicy.AllowNacos` 授权远端导入。`Prepare` 冻结声明，`Finish` 才用已有客户端读取 Nacos，把原文和服务端 MD5 交给配置加载器。远端文档沿原声明位置与文件和通配组装配。客户端的连接与生命周期由宿主管理。

[有界配置解析](../naml/README.md) · [Nacos 配置读取](../nanacos/README.md)
