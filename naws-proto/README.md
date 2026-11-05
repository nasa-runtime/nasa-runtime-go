# naws-proto

长连接的消息与控制结构编解码。导入 `nasa/naws-proto`，Go package 标识符为 `naws_proto`。本组件不建立网络连接，也不执行鉴权。

## 模式与结构

| Mode | 线上的 ordinal | 当前支持 |
| --- | --- | --- |
| `JsonBytes` | 0 | JSON 表示 |
| `VarintTlv` | 1 | 标签与变长编码 |
| `BitpackTlv` | 2 | presence bitmap 与按 tag 排列的字段 |
| `FastFixed` | 3 | 标识可识别，编码/解码返回不支持错误 |

内置 `Message`、`AuthRequest`、`AuthResponse`、`CloseReason`、`ClusterEvent`。每种结构通过 `Encode(mode)` 与 `Decode(mode, data)` 使用共同模式；字段 tag、整数宽度、空值和模式 ordinal 是线协议，不能根据字段声明次序随意变更。

## 空值与所有权

可选字符串使用 `*string`；可选字节和数组区分 nil 与非 nil 空切片。字符串数组还可含 nil 元素。整数和布尔字段按结构合同编码，零不自动等于缺失。JSON 的字段与数组语义见 [schema.go](schema.go) 和 [json.go](json.go)。

解码返回错误时不要发布部分业务对象。宿主限制输入长度和嵌套数据规模，网络 frame 边界由 naws 处理；编解码成功不证明消息来自受信任节点。需要保留或并发修改输入输出时，按具体入口确认副本与别名，不能假设所有路径都深拷贝。

## 配置与能力边界

无 YAML 或全局初始化。模式必须由双方显式协商，不支持的模式不能静默降级。当前没有 Rust 的 ProtocolBytes 派生宏或任意用户结构 schema 生成器；内置结构可互通不代表所有业务 payload 都自动兼容。

[长连接](../naws/README.md) · [接收容量](../naws/docs/receive-budget.md)
