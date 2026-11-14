//go:build linux || darwin

package natxsqlite

import "golang.org/x/sys/unix"

// storageStats 业务作用：以原已保活目录fd取得WAL元数据与磁盘空间，不通过可替换路径跟随符号链接。
// 参数说明: 无。
// 返回：实际可用字节和WAL长度；WAL已不存在为零，异常类型或权限先按文件失权返回，统计错误不泄露OS材料。
func (f *ownedFiles) storageStats() (available, wal uint64, err error) {
	fd := int(f.directory.Fd())
	var stat unix.Stat_t
	err = unix.Fstatat(fd, f.name+"-wal", &stat, unix.AT_SYMLINK_NOFOLLOW)
	if err == nil && stat.Mode&unix.S_IFMT == unix.S_IFREG && stat.Nlink == 0 {
		// 原生关闭可能刚删除旧WAL，只重新检查一次当前名字；不把零链接旧快照当作有效大小。
		err = unix.Fstatat(fd, f.name+"-wal", &stat, unix.AT_SYMLINK_NOFOLLOW)
	}
	if err != nil && err != unix.ENOENT {
		return 0, 0, ErrFileIdentity
	}
	if err == nil {
		if !validPrivateFile(stat) || stat.Size < 0 {
			return 0, 0, ErrFileIdentity
		}
		wal = uint64(stat.Size)
	}
	available, err = filesystemAvailable(fd)
	return available, wal, err
}
