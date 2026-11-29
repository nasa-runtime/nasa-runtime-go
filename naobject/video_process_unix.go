//go:build linux || darwin

package naobject

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// configureVideoCommand 业务作用：把本次解码进程放进独立进程组，取消时一并停止组内工作。
// 参数说明：
// - cmd：尚未启动且由本次实际解码独占的子进程。
// 返回：设置真实的取消动作，已退出的进程保持成功等待语义。
func configureVideoCommand(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
}
