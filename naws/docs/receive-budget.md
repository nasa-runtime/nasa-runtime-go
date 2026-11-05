# 长连接接收与容量

[中文](receive-budget.md) | [English](receive-budget.en.md)

当前 Go 服务端分别限制单帧、WebSocket 外层 message、出站队列条数/字节和 Async handler 并发。上限字段与默认值见 [naws](../README.md)。

## 计量边界

一个外层 WebSocket message 可以携带多个内部 frame，因此外层聚合字节与内部声明长度都需要约束。handler 并发上限不限制尚未进入 handler 的连接缓冲、认证等待者或业务保留的 payload 副本。

当前没有 Rust 受管接收层的共享 retained-byte owner，也没有配置化的总连接/未认证连接准入上限。部署方应在代理、连接准入和业务层分别约束这些资源；不能用单帧 MaxFrame 估算整个进程最多占用同样的内存。

## 结果与关闭

入队、写出 socket、远端读取与业务提交是不同确认。拥塞或断开可能丢失本地队列内容，重连不证明原消息没有生效。需要可靠交付时由业务协议保留稳定身份、确认和恢复责任。

停止等待不等于 handler 已退出；借用连接、payload 和其它资源的回调必须真正返回后才能释放相关责任。公开容量说明仅覆盖当前已有的字段，不包含隐含的全局内存保证。
