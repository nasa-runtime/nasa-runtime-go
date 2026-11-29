//go:build !linux && !darwin

package naobject

import (
	"context"
	"os"
)

// lockObjectFile 业务作用：缺少已支持的文件锁语义时拒绝取得物理协调权。
// 参数说明: 无。
// 返回：平台不可用错误，原分片和登记保持原状。
func lockObjectFile(_ context.Context, _ *os.File, _ bool) error {
	return ioErr("当前平台不支持对象文件锁")
}
