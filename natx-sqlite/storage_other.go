//go:build !linux && !darwin

package natxsqlite

// storageStats 业务作用：未提供文件权威的平台不伪造可用空间或WAL证据。
// 参数说明: 无。
// 返回：固定不支持错误，不执行文件IO。
func (f *ownedFiles) storageStats() (uint64, uint64, error) {
	return 0, 0, ErrFileUnsupported
}
