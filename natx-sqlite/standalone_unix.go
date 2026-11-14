//go:build linux || darwin

package natxsqlite

import "golang.org/x/sys/unix"

// standalone 业务作用：恢复源必须是无需任何活动日志的独立备份，拒绝孤立或未知sidecar而不删除材料。
// 参数说明: 无。
// 返回：在原目录fd下三种sidecar均明确缺失才nil；任何存在或IO失证固定拒绝，调用方持真实文件引用。
func (f *ownedFiles) standalone() error {
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		var stat unix.Stat_t
		if unix.Fstatat(int(f.directory.Fd()), f.name+suffix, &stat, unix.AT_SYMLINK_NOFOLLOW) != unix.ENOENT {
			return ErrRestoreSource
		}
	}
	return nil
}
