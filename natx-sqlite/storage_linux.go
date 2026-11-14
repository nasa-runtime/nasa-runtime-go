package natxsqlite

import (
	"math"
	"math/bits"

	"golang.org/x/sys/unix"
)

// filesystemAvailable 业务作用：从原目录句柄读取非特权可用空间，在宽乘积中饱和收敛避免溢出误拒或绕过。
// 参数说明：
// - directory：仍由原文件引用保活的目录fd，不是宿主可替换路径。
// 返回：f_bavail乘fragment大小；无fragment时采用块大小，系统统计失败固定拒绝。
func filesystemAvailable(directory int) (uint64, error) {
	var stats unix.Statfs_t
	if unix.Fstatfs(directory, &stats) != nil {
		return 0, ErrStorageObservation
	}
	unit := stats.Frsize
	if unit <= 0 {
		unit = stats.Bsize
	}
	if unit <= 0 {
		return 0, ErrStorageObservation
	}
	high, low := bits.Mul64(stats.Bavail, uint64(unit))
	if high != 0 {
		return math.MaxUint64, nil
	}
	return low, nil
}
