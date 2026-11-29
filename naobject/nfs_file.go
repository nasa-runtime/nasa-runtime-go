package naobject

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

const nfsFileNameAttempts = 1024

// Upload 业务作用：在宿主管理的根内完整写入文件并独占发布，按业务策略处理图片。
// 参数说明：
// - ctx：文件准备、写入和发布的期限。
// - data：完整文件正文，调用期间须保持稳定。
// - filename：用于识别原文件扩展名。
// - prefixPath：由宿主指定且控制写权限的落盘根。
// - postfixPath：根内的业务子目录。
// - prefixName：目标文件的业务名称前缀。
// 返回：已确认对象的相对路径。发布前失败不产生目标，发布后目录同步失败时随错误返回已可见路径。
func (n *NasaNfs) Upload(ctx context.Context, data []byte, filename, prefixPath, postfixPath, prefixName string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ext := nfsExt(filename)
	directory := strings.TrimSuffix(strings.TrimPrefix(postfixPath, "/"), "/")
	if directory == "" {
		directory = "."
	}
	name := prefixName + "." + ext
	if prefixPath == "" || !validNFSFileComponent(prefixName) || !validNFSFileComponent(ext) ||
		!filepath.IsLocal(name) || name == "." || len(name) > 255 || len(directory) > 4096 ||
		!fs.ValidPath(directory) || strings.ContainsRune(directory, '\\') || strings.ContainsFunc(directory, unicode.IsControl) {
		return "", ioErr("NFS 文件目标无效")
	}
	localDir, err := filepath.Localize(directory)
	if err != nil {
		return "", ioErr("NFS 目标目录无效: %v", err)
	}

	// 在取得任何公开名称之前完成图片转换，无法解码的内容不占用目标。
	compress := &n.config.ImageCompress
	if imageCompressApplies(compress, ext) {
		if selected := selectThreshold(compress.Thresholds, int64(len(data))); selected != nil && shouldCompress(selected) {
			data, err = compressWithThreshold(data, selected)
			if err != nil {
				return "", err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := os.MkdirAll(prefixPath, 0o755); err != nil {
		return "", ioErr("准备 NFS 受信根失败: %v", err)
	}
	root, err := os.OpenRoot(prefixPath)
	if err != nil {
		return "", ioErr("无法取得 NFS 受信根: %v", err)
	}
	defer root.Close()

	// 目录定位继承原根边界，不能通过子目录符号链接取得根外发布资格。
	if err := root.MkdirAll(localDir, 0o755); err != nil {
		return "", ioErr("准备 NFS 目标目录失败: %v", err)
	}
	destination, err := root.OpenRoot(localDir)
	if err != nil {
		return "", ioErr("无法取得 NFS 目标目录: %v", err)
	}
	defer destination.Close()
	name, err = publishNFSFile(ctx, root, destination, localDir, prefixName, ext, data)
	if err != nil {
		return "", err
	}
	relative := filepath.ToSlash(filepath.Join(localDir, name))
	if !os.IsPathSeparator(prefixPath[len(prefixPath)-1]) || strings.HasPrefix(postfixPath, "/") || postfixPath == "" {
		relative = "/" + relative
	}

	// 完整文件已发布，目录同步失败仍返回原路径供调用方核对物理对象。
	return relative, syncNFSChunkDirectory(root, localDir)
}

// validNFSFileComponent 业务作用：约束组成对象目录或文件名的业务片段。
// 参数说明：
// - value：目标文件名中的单个业务片段。
// 返回：合法 UTF-8 且没有分隔符或控制字符时为真。
func validNFSFileComponent(value string) bool {
	return utf8.ValidString(value) && !strings.ContainsAny(value, "/\\") && !strings.ContainsFunc(value, unicode.IsControl)
}

// publishNFSFile 业务作用：写完并同步私有文件后，在原根的目标目录独占发布。
// 参数说明：
// - ctx：实际落盘的期限。
// - root：已持有的业务根。
// - destination：根内原目标目录的已打开句柄。
// - localDir：可从原业务根读回的目标父路径。
// - prefixName：候选文件的原名称前缀。
// - ext：原对象后缀。
// - body：已经完成业务校验的全量写入内容。
// 返回：成功发布且可按原根查证的文件名。失败回收该次私有暂存。
func publishNFSFile(ctx context.Context, root, destination *os.Root, localDir, prefixName, ext string, body []byte) (string, error) {
	token, err := newNFSChunkToken()
	if err != nil {
		return "", err
	}
	stage := ".nasa-nfs-file-" + token
	if err := destination.Mkdir(stage, 0o700); err != nil {
		return "", ioErr("创建 NFS 私有暂存失败: %v", err)
	}
	payload := filepath.Join(stage, "payload")
	defer func() {
		_ = destination.Remove(payload)
		_ = destination.Remove(stage)
	}()
	file, err := destination.OpenFile(payload, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", ioErr("打开 NFS 私有文件失败: %v", err)
	}
	_, writeErr := io.Copy(file, nfsChunkContextReader{
		ctx:    ctx,
		reader: bytes.NewReader(body),
	})
	if writeErr != nil {
		_ = file.Close()
		return "", ioErr("写入 NFS 暂存文件失败: %v", writeErr)
	}
	physical, statErr := file.Stat()
	if err := errors.Join(statErr, file.Sync(), file.Close()); err != nil {
		return "", ioErr("同步 NFS 暂存文件失败: %v", err)
	}
	for index := range nfsFileNameAttempts {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		name := prefixName + "." + ext
		if index != 0 {
			name = fmt.Sprintf("%s(%d).%s", prefixName, index, ext)
		}
		if len(name) > 255 {
			return "", ioErr("NFS 同名文件的候选名称超出长度限制")
		}
		// 同一文件系统的独占链接保证名称出现时正文已写完，已有目标在碰撞时继续保留。
		err := destination.Link(payload, name)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return "", ioErr("独占发布 NFS 文件失败: %v", err)
		}
		// 从原根验证物理文件，子目录被换位时不能把其它位置当成成功回执。
		visible, err := root.Lstat(filepath.Join(localDir, name))
		if err != nil || !os.SameFile(visible, physical) {
			return "", ioErr("NFS 发布对象在原目标不可确认")
		}
		return name, nil
	}
	return "", ioErr("NFS 同名文件已达到候选上限")
}
