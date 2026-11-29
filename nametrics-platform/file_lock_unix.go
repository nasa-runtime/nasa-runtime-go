//go:build linux || darwin

package nametrics_platform

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// lockPlatformFile 业务作用：在真实普通文件上取得非阻塞进程排他锁，阻止跟随锁文件符号链接。
// 参数说明：
// - filename：调用者已经验证的原绝对文件位置。
// 返回：持有 OS 排他权的文件，既有持有者、特殊文件或打开失败拒绝。
func lockPlatformFile(filename string) (*os.File, error) {
	fd, err := unix.Open(filename, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0600)
	if err != nil {
		return nil, ErrPlatformFile
	}
	file := os.NewFile(uintptr(fd), filename)
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, ErrPlatformFile
	}
	// 持有 OS 锁的描述符随控制器生命周期关闭，其它副本不能靠进程内状态同时获得权力。
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = file.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, ErrAuthorityHeld
		}
		return nil, ErrPlatformFile
	}
	return file, nil
}

// openPlatformFileRead 业务作用：在既有文件的归属复验时避免经过替换的符号链接或阻塞于特殊文件。
// 参数说明：
// - filename：原平台文件的明确路径。
// 返回：可用于比对物理身份的普通读取句柄，打开失败保留稳定错误。
func openPlatformFileRead(filename string) (*os.File, error) {
	fd, err := unix.Open(filename, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, ErrPlatformFile
	}
	return os.NewFile(uintptr(fd), filename), nil
}
