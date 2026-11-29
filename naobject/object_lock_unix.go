//go:build linux || darwin

package naobject

import (
	"context"
	"errors"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// lockObjectFile 业务作用：让同一物理标记上的发布、登记或回收按原文件锁协调。
// 参数说明：
// - ctx：等待前一持有者释放的期限。
// - file：已经打开并受原物理根控制的实际锁身份。
// - exclusive：需要排除所有其他持有者时为真。
// 返回：持有请求的文件锁时成功，关闭描述符释放；超时或文件系统不支持时拒绝。
func lockObjectFile(ctx context.Context, file *os.File, exclusive bool) error {
	mode := unix.LOCK_SH
	if exclusive {
		mode = unix.LOCK_EX
	}
	wait := time.NewTicker(10 * time.Millisecond)
	defer wait.Stop()
	for ctx.Err() == nil {
		err := unix.Flock(int(file.Fd()), mode|unix.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			return ioErr("取得对象文件锁失败: %v", err)
		}
		select {
		case <-ctx.Done():
		case <-wait.C:
		}
	}
	return ctx.Err()
}
