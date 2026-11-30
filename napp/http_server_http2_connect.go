//go:build go1.28

package napp

import "net/http"

// enableHTTP2ConnectProtocol 业务作用：仅对当前物理监听开放标准驱动的 Extended CONNECT 协商。
// 参数说明：
// - config：该监听在绑定前私有的 HTTP/2 设置。
// 返回：驱动可以在该监听发送协商设置并保留协议字段时为 true。
func enableHTTP2ConnectProtocol(config *http.HTTP2Config) bool {
	config.EnableConnectProtocol = true
	return true
}
