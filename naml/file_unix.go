//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package naml

import (
	"os"
	"syscall"
)

const fileAccessSupported = true

// openConfigFile 业务作用：在固定目录能力内打开文件，避免路径变成 FIFO 后等待写入者。
// 参数说明：
// - root：宿主借出的目录能力。
// - path：已校验的根内相对路径。
// 返回：只读句柄或底层错误；调用者必须检查实际文件类型并承担关闭责任。
func openConfigFile(root *os.Root, path string) (*os.File, error) {
	return root.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}

// configFileIdentity 业务作用：提取实际文件身份，以有限表检测有序来源中的硬链接和符号链接重复。
// 参数说明：
// - info：实际打开文件取得的元数据，不接受外部自造的身份替代。
// 返回：设备与 inode 组成的身份及有效性；无法取得身份时拒绝去重裁决。
func configFileIdentity(info os.FileInfo) ([2]uint64, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return [2]uint64{}, false
	}
	return [2]uint64{uint64(stat.Dev), uint64(stat.Ino)}, true
}
