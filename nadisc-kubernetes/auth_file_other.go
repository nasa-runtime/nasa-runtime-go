//go:build !unix

package nadisc_kubernetes

import (
	"os"

	"nasa/nadisc"
)

// openCredentialFile 业务作用：在缺少非阻塞文件类型门禁的平台拒绝创建认证文件读取责任。
// 参数说明: 无。
// 返回：文件认证来源不可用，调用者仍可使用已准备的 HTTPS 传输。
func openCredentialFile(string) (*os.File, error) {
	return nil, nadisc.ErrConfig
}
