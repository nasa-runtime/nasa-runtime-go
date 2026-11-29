//go:build !linux && !darwin

package naobject

import "os/exec"

// configureVideoCommand 业务作用：沿用本平台的标准上下文取消，触发直接子进程退出。
// 参数说明: 无。
// 返回：维持宿主平台可用的直接子进程取消行为。
func configureVideoCommand(_ *exec.Cmd) {
}
