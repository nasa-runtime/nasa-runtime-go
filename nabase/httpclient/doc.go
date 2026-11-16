// Package httpclient 提供具名共享HTTP客户端、有限原始响应与显式服务发现调用。
//
// 普通HTTP(S)目标默认直连，lb目标及Service+Path使用借用的Discovery；
// HTTPHostAsService可将明确选定场景中的普通HTTP主机解释为服务名。
// 强制External永远直连，内部发现失败或空集不回退到DNS或其他场景。
// 来源实现AdmissionDiscovery时，在原候选撤权边界内一次提交有界传输工作；
// 撤权不抹去已提交责任，来源错误不能证明请求未发送。
// 未显式声明User-Agent时统一发送nasa-runtime-go，业务显式值包括空值优先。
//
// NewClient借用并发安全RoundTripper，NewOwnedClient创建独立连接池；
// Discovery始终借用，不修改、关闭或注册它。StopAdmission先永久撤销新调用，
// Close等待真实排干及关闭日志，并仅清理自有连接池。
// 调用额度覆盖发现、传输、读取、请求与响应正文关闭以及最终日志的真实退出；
// context到期不代表忽略取消的实现已经退出。底层传输必须履行请求正文关闭合同。
// 组件只执行一次RoundTrip，不跟随重定向；传输自身可能进行协议重试，
// 传输失败不能证明业务未发送。完整非2xx响应与StatusError一起交付。
package httpclient
