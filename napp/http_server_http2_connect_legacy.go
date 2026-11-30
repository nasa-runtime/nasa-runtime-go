//go:build !go1.28

package napp

import "net/http"

// enableHTTP2ConnectProtocol 业务作用：让缺少每监听协议设置的引擎拒绝显式启用。
// 参数说明：
// - config：当前监听的 HTTP/2 设置。
// 返回：没有独立协议开关时为 false，原设置及进程范围保持独立。
func enableHTTP2ConnectProtocol(config *http.HTTP2Config) bool {
	return false
}
