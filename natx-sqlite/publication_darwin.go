package natxsqlite

import (
	"os"

	"golang.org/x/sys/unix"
)

// durablePublicationFile 业务作用：候选发布前同时确认fsync与硬件刷新，保持本地SQLite持久化边界。
// 参数说明：
// - file：原创建身份仍由真实引用保活的候选fd。
// 返回：Sync和F_FULLFSYNC都实际成功才nil，失败保留未发布事实。
func durablePublicationFile(file *os.File) error {
	if file.Sync() != nil {
		return ErrBackupPublication
	}
	if _, err := unix.FcntlInt(file.Fd(), unix.F_FULLFSYNC, 0); err != nil {
		return ErrBackupPublication
	}
	return nil
}
