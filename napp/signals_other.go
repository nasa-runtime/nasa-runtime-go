//go:build !(aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris)

package napp

import "os"

// processSignalList 业务作用：在非Unix平台限定为Go支持的可移植中断订阅。
// 参数说明: 无。
// 返回：仅Interrupt，不声称平台具备Unix SIGTERM处理语义。
func processSignalList() []os.Signal {
	return []os.Signal{os.Interrupt}
}
