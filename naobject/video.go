package naobject

import (
	"context"
	"fmt"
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

	videoBytes, err := os.ReadFile(nfsVideo)
	if err != nil {
		return "", ioErr("读取本地视频 %s: %v", nfsVideo, err)
	}
	s3Relative, err := s3.Upload(ctx, videoBytes, p.Filename, p.PrefixPath, p.PostfixPath, p.PrefixName)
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

// s3MergeFrames 业务作用：从原上传分片恢复视频并发布配置的派生帧。
// 参数说明：
// - ctx：原分片读取、本地处理和派生上传的期限。
// - s3：管理分片和帧对象的后端。
// - root：本次合并一直持有的磁盘暂存根，缓存模式为空。
// - p：主视频的原身份和派生配置。
// - key：主视频实际使用的远端对象 key。
// - uploadID：参与主对象合并的原上传身份。
// - parts：已验证次序的原分片回执。
// 返回：全部指定派生帧确认后成功；原材料或任一派生失败时返回错误。
func s3MergeFrames(ctx context.Context, s3 *NasaAwsS3, root *os.Root, p UploadParam, key, uploadID string, parts []partETag) error {
	cfg := &s3.config
	store := s3.store
	nfs := s3.nfs
	filename := p.Filename

	// 采用合并时确认的会话和片序。任一原片缺失都不能交付派生输出。
	var buf []byte
	for _, pe := range parts {
		var data []byte
		if cfg.ChunkDataCache {
			b, err := store.HGet(ctx, filename+"_data", fmt.Sprintf("%d", pe.number))
			if err != nil {
				return err
			}
			if b == nil {
				return chunkErr("缺分片数据 %s_data/%d", filename, pe.number)
			}
			data = b
		} else {
			b, err := s3.readDiskChunk(ctx, root, key, uploadID, pe)
			if err != nil {
				return err
			}
			data = b
		}
		buf = append(buf, data...)
	}

	ym, err := dateFormatYMPath()
	if err != nil {
		return ioErr("date format: %v", err)
	}
	postfixPath := "/" + ym
	fnOnly := key
	if i := strings.LastIndexByte(key, '/'); i >= 0 {
		fnOnly = key[i+1:]
	}
	prefixName := stripExt(fnOnly)

	relative, err := nfs.Upload(ctx, buf, fnOnly, p.PrefixPath, postfixPath, prefixName)
	if err != nil {
		return err
	}
	videoFile := p.PrefixPath + relative

	// 本地中转视频只供本次派生，退出时归还其空间。
	defer func() {
		_ = os.Remove(videoFile)
	}()

	for i := range p.VideoFrames {
		framePath, err := frameToPic(ctx, videoFile, &p.VideoFrames[i])
		if err != nil {
			return err
		}
		fname := fileName(framePath)
		pn := stripExt(fname)
		bytes, err := os.ReadFile(framePath)
		if err != nil {
			return ioErr("读取取帧文件 %s: %v", framePath, err)
		}
		if _, err := s3.Upload(ctx, bytes, fname, "", postfixPath, pn); err != nil {
			return err
		}
		_ = os.Remove(framePath)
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
