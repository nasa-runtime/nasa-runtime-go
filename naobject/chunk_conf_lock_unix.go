//go:build linux || darwin

package naobject

import (
	"context"
	"errors"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// lockChunkConf 业务作用：串行化同一物理暂存根内的登记、发布和回收。
// 参数说明：
// - ctx：等待前一持有者释放的期限。
// - root：实际暂存根，目录本身是稳定的锁身份。
// 返回：持有独占权的目录描述符，调用方关闭时释放；取消或文件系统不支持时拒绝。
func lockChunkConf(ctx context.Context, root *os.Root) (*os.File, error) {
	directory, err := root.Open(".")
	if err != nil {
		return nil, ioErr("打开 S3 暂存锁失败: %v", err)
	}
	wait := time.NewTicker(10 * time.Millisecond)
	defer wait.Stop()
	for ctx.Err() == nil {
		err = unix.Flock(int(directory.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return directory, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			_ = directory.Close()
			return nil, ioErr("取得 S3 暂存锁失败: %v", err)
		}
		select {
		case <-ctx.Done():
		case <-wait.C:
		}
	}
	_ = directory.Close()
	return nil, ctx.Err()
}
