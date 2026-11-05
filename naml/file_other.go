//go:build !darwin && !linux && !freebsd && !netbsd && !openbsd && !dragonfly

package naml

import "os"

const fileAccessSupported = false

// openConfigFile 业务作用：拒绝尚未提供受控非阻塞文件打开合同的平台。
// 参数说明：
// - root：未被访问的目录能力。
// - path：未被打开的来源路径。
// 返回：固定 Unsupported，不降级为可能无限等待特殊文件的普通打开。
func openConfigFile(root *os.Root, path string) (*os.File, error) {
	return nil, &ConfigError{kind: Unsupported}
}

// configFileIdentity 业务作用：拒绝尚无受控文件合同的平台身份推断。
// 参数说明：
// - info：未被使用的文件元数据。
// 返回：无有效身份，不退化为文件名比较。
func configFileIdentity(info os.FileInfo) ([2]uint64, bool) {
	return [2]uint64{}, false
}
