//go:build !linux && !darwin

package natxsqlite

type ownedFiles struct {
	path string
}

// acquireFiles 业务作用：在未实现本地文件权威的平台明确拒绝，避免以弱替代锁开放数据库文件。
// 参数说明：
// - options：原文件声明，不执行其中路径IO。
// 返回：固定不支持错误，无文件、进程登记或后台责任。
func acquireFiles(options FileOptions) (*ownedFiles, *fileReservation, bool, error) {
	return nil, nil, false, ErrFileUnsupported
}

// verify 业务作用：阻止未支持平台伪造文件身份确认。
// 参数说明: 无。
// 返回：固定不支持错误，不执行IO。
func (f *ownedFiles) verify() error {
	return ErrFileUnsupported
}

// close 业务作用：为未取得任何文件的平台保持统一收尾接口。
// 参数说明: 无。
// 返回：固定不支持错误，不释放不存在的文件权威。
func (f *ownedFiles) close() error {
	return ErrFileUnsupported
}
