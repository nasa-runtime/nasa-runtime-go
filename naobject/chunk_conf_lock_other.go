//go:build !linux && !darwin

package naobject

import (
	"context"
	"os"
)

// lockChunkConf 业务作用：缺少已支持的磁盘排他语义时拒绝修改持久暂存。
// 参数说明: 无。
// 返回：平台不可用错误，原分片和登记保持原状。
func lockChunkConf(_ context.Context, _ *os.Root) (*os.File, error) {
	return nil, ioErr("当前平台不支持 S3 磁盘暂存登记锁")
}
