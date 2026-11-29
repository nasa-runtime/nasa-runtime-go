package naobject

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"
)

// frameOutputPath 业务作用：固定视频派生帧的本地定位，供提取和上传两端采用。
// 参数说明：
// - videoPath：已落盘的原视频路径。
// - vf：帧的名称后缀和格式。
// 返回：派生帧的相对或绝对本地路径，路径基准沿用原视频。
func frameOutputPath(videoPath string, vf *VideoFrame) string {
	stem := videoPath
	if i := strings.LastIndexByte(videoPath, '.'); i >= 0 {
		stem = videoPath[:i]
	}
	return fmt.Sprintf("%s%s.%s", stem, vf.Extension, vf.Format)
}

// frameToPic 业务作用：通过宿主 ffmpeg 从原视频提取一帧并按配置输出。
// 参数说明：
// - ctx：进程执行及退出的期限。
// - videoPath：宿主已准备妥当的本地媒体。
// - vf：待提取时刻、缩放、编码和本地命名约定。
// 返回：进程成功且本地帧存在时交付路径，进程或输出异常时返回错误。
func frameToPic(ctx context.Context, videoPath string, vf *VideoFrame) (string, error) {
	out := frameOutputPath(videoPath, vf)

	args := []string{"-y"}
	if vf.Time > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.3f", float64(vf.Time)/1000.0))
	}
	args = append(args, "-i", videoPath)
	args = append(args, "-frames:v", "1")

	// 单边约束沿用源比例。双边尺寸由调用方选择放入边界或拉伸到指定大小。
	if vf.Width > 0 || vf.Height > 0 {
		var scale string
		keep := vf.KeepAspectRatio == nil || *vf.KeepAspectRatio
		switch {
		case vf.Width > 0 && vf.Height > 0 && !keep:
			scale = fmt.Sprintf("scale=%d:%d", vf.Width, vf.Height)
		case vf.Width > 0 && vf.Height > 0:
			scale = fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease", vf.Width, vf.Height)
		case vf.Width > 0:
			scale = fmt.Sprintf("scale=%d:-1", vf.Width)
		default: // vf.Height > 0
			scale = fmt.Sprintf("scale=-1:%d", vf.Height)
		}
		args = append(args, "-vf", scale)
	}

	// 把宿主的大小比例映射至有损编码的质量区间。
	if vf.CompSize > 0.0 && vf.CompSize < 1.0 {
		q := int(math.Round(2.0 + (1.0-float64(vf.CompSize))*29.0))
		args = append(args, "-q:v", fmt.Sprintf("%d", q))
	}
	args = append(args, out)

	// 等待实际取帧进程退出，再向上传流程交付本地输出。
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	if err := cmd.Run(); err != nil {
		return "", ioErr("ffmpeg run: %v", err)
	}
	if _, err := os.Stat(out); err != nil {
		return "", backendErr("ffmpeg 取帧未产出: %s", out)
	}
	return out, nil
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
