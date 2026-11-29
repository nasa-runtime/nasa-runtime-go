package naobject

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// frameOutputPath 业务作用：固定视频派生帧的本地定位，供提取和上传两端采用。
// 参数说明：
// - videoPath：已落盘的原视频路径。
// - vf：帧的名称后缀和格式。
// 返回：派生帧的相对或绝对本地路径，路径基准沿用原视频。
func frameOutputPath(videoPath string, vf *VideoFrame) string {
	stem := strings.TrimSuffix(videoPath, filepath.Ext(videoPath))
	return fmt.Sprintf("%s%s.%s", stem, vf.Extension, vf.Format)
}

// frameToPic 业务作用：从已打开的本地原视频取得受限的单帧并独占发布。
// 参数说明：
// - ctx：进程执行及退出的期限。
// - videoPath：宿主已准备妥当的本地媒体。
// - vf：待提取时刻、缩放、编码和本地命名约定。
// 返回：关闭子进程且确认完整帧已发布时返回路径；已有输出文件及运行失败时保留原对象。
func frameToPic(ctx context.Context, videoPath string, vf *VideoFrame) (string, error) {
	out := frameOutputPath(videoPath, vf)
	root, err := os.OpenRoot(filepath.Dir(videoPath))
	if err != nil {
		return "", ioErr("打开取帧目录失败: %v", err)
	}
	defer root.Close()
	file, err := openStagedRegularFile(root, filepath.Base(videoPath))
	if err != nil {
		return "", err
	}
	defer file.Close()
	body, err := runVideoFrame(ctx, file, nfsExt(videoPath), vf)
	if err != nil {
		return "", err
	}
	if err := publishVideoFrame(ctx, root, filepath.Base(out), body); err != nil {
		return "", err
	}
	return out, syncNFSChunkDirectory(root, ".")
}

// s3UploadWithFrames 业务作用：发布主视频及已在本地生成的派生帧。
// 参数说明：
// - ctx：本地处理及远端上传的共同期限。
// - s3：当前主视频和派生帧所属的后端。
// - p：原视频、目标目录和派生帧列表。
// 返回：上传完成后的主视频路径，主对象或派生失败时返回错误。
func s3UploadWithFrames(ctx context.Context, s3 *NasaAwsS3, p UploadParam) (string, error) {
	nfs := s3.nfs
	var delFiles []string

	relative, err := nfs.UploadParam(ctx, p)
	if err != nil {
		return "", err
	}
	nfsVideo := p.PrefixPath + relative
	delFiles = append(delFiles, nfsVideo)

	// 本次中转的本地文件由该上传调用负责回收，已写入的远端对象各自保留。
	defer func() {
		for _, f := range delFiles {
			_ = os.Remove(f)
		}
	}()

	s3Relative, err := s3.Upload(ctx, p.Data, p.Filename, p.PrefixPath, p.PostfixPath, p.PrefixName)
	if err != nil {
		return "", err
	}
	for i := range p.VideoFrames {
		framePath := frameOutputPath(nfsVideo, &p.VideoFrames[i])
		delFiles = append(delFiles, framePath)
		frameName := fileName(framePath)
		prefixName := stripExt(frameName)
		bytes, err := os.ReadFile(framePath)
		if err != nil {
			return "", ioErr("读取取帧文件 %s: %v", framePath, err)
		}
		if _, err := s3.Upload(ctx, bytes, frameName, p.PrefixPath, p.PostfixPath, prefixName); err != nil {
			return "", err
		}
	}
	return s3Relative, nil
}

// assembleS3Video 业务作用：在消耗原 multipart 会话前将原分片流式组装到同一个有界本地文件。
// 参数说明：
// - ctx：读取和组装原分片的期限。
// - s3：持有待合并分片的原后端。
// - root：本次合并一直持有的磁盘暂存根，缓存模式为空。
// - p：原缓存身份及宿主授权的拼装目录。
// - key：本次上传实际使用的远端对象。
// - uploadID：参与主对象合并的原上传 ID。
// - parts：已验证次序的原分片回执。
// 返回：完整暂存文件和归还动作；缺失、超量或冲突时立即释放准备材料。
func assembleS3Video(ctx context.Context, s3 *NasaAwsS3, root *os.Root, p UploadParam, key, uploadID string, parts []partETag) (*os.File, func(), error) {
	file, release, err := openVideoScratch(p.PrefixPath)
	if err != nil {
		return nil, nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			release()
		}
	}()
	remaining := int64(maxVideoSourceBytes)
	for _, part := range parts {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if root != nil {
			n, err := s3.copyDiskVideoPart(ctx, root, key, uploadID, part, file, remaining)
			if err != nil {
				return nil, nil, err
			}
			remaining -= n
			continue
		}
		data, err := readVideoChunk(ctx, s3.store, p.Filename+"_data", part.number, remaining)
		if err != nil {
			return nil, nil, err
		}
		if _, err := file.Write(data); err != nil {
			return nil, nil, ioErr("拼装原视频失败: %v", err)
		}
		remaining -= int64(len(data))
	}
	if err := validateVideoInputSize(maxVideoSourceBytes - remaining); err != nil {
		return nil, nil, err
	}
	transferred = true
	return file, release, nil
}

// s3MergeFrames 业务作用：从已经组装完整的原视频派生各帧并提交到 S3。
// 参数说明：
// - ctx：实际解码和派生发布共同的期限。
// - s3：主对象和帧所属的原后端。
// - file：本次合并已经准备好的无目录项普通文件。
// - p：主视频原格式与冻结的帧声明。
// - key：实际主视频的对象 key。
// 返回：所有帧确认发布后成功；任一派生失败时返回错误。
func s3MergeFrames(ctx context.Context, s3 *NasaAwsS3, file *os.File, p UploadParam, key string) error {
	ym, err := dateFormatYMPath()
	if err != nil {
		return ioErr("date format: %v", err)
	}
	postfixPath := "/" + ym
	for i := range p.VideoFrames {
		frame := &p.VideoFrames[i]
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return ioErr("重置原视频读取位置失败: %v", err)
		}
		data, err := runVideoFrame(ctx, file, nfsExt(p.Filename), frame)
		if err != nil {
			return err
		}
		name := frameOutputPath(fileName(key), frame)
		if _, err := s3.Upload(ctx, data, name, "", postfixPath, stripExt(name)); err != nil {
			return err
		}
	}
	return nil
}

// fileName 业务作用：从媒体定位提取用于派生上传的文件名。
// 参数说明：
// - path：由媒体流程使用的斜杠分段路径。
// 返回：最后一段文件名。
func fileName(path string) string {
	if i := strings.LastIndexByte(path, '/'); i >= 0 {
		return path[i+1:]
	}
	return path
}

// stripExt 业务作用：取得将被复用为新对象前缀的媒体名称。
// 参数说明：
// - name：包含可选扩展名的原文件名。
// 返回：去除最后一段扩展名后的业务名称。
func stripExt(name string) string {
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		return name[:i]
	}
	return name
}
