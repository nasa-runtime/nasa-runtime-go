package natxsqlite

import (
	"math"
	"math/bits"

	"golang.org/x/sys/unix"
)

// filesystemAvailable 业务作用：从原目录句柄读取非特权可用空间，使用平台块单位并防止乘积溢出。
// 参数说明：
// - directory：仍由原文件引用保活的目录fd，不是宿主可替换路径。
// 返回：实际f_bavail乘块大小，超出uint64饱和；统计失证固定拒绝，不改文件内容或权限。
func filesystemAvailable(directory int) (uint64, error) {
	var stats unix.Statfs_t
	if unix.Fstatfs(directory, &stats) != nil || stats.Bsize == 0 {
		return 0, ErrStorageObservation
	}
	high, low := bits.Mul64(stats.Bavail, uint64(stats.Bsize))
	if high != 0 {
		return math.MaxUint64, nil
	}
	return low, nil
}
