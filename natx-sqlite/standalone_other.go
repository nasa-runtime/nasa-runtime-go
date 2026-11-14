//go:build !linux && !darwin

package natxsqlite

// standalone 业务作用：未实现文件权威的平台不声称备份已经独立。
// 参数说明: 无。
// 返回：固定不支持错误，不执行文件IO。
func (f *ownedFiles) standalone() error {
	return ErrFileUnsupported
}
