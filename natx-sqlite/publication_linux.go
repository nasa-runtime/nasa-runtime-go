package natxsqlite

import "os"

// durablePublicationFile 业务作用：发布前确认候选文件数据与元数据已同步，不以原生关闭代替持久化。
// 参数说明：
// - file：原创建身份仍由真实引用保活的候选fd。
// 返回：实际Sync成功才nil，失败不继续发布。
func durablePublicationFile(file *os.File) error {
	if file.Sync() != nil {
		return ErrBackupPublication
	}
	return nil
}
