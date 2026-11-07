//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package napp

import (
	"os"
	"syscall"
)

// processSignalList 业务作用：限定Unix控制面只接收中断与终止信号，不扩大到进程其它信号处理。
// 参数说明: 无。
// 返回：Interrupt和SIGTERM的固定列表，顺序用于内部封闭枚举映射。
func processSignalList() []os.Signal {
	return []os.Signal{os.Interrupt, syscall.SIGTERM}
}
