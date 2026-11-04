// video.go —— 视频取帧（外挂 ffmpeg CLI，对照 Rust oss/video.rs 用 ffmpeg-sidecar）。
//
// 用 ffmpeg CLI：-ss 定位 + -frames:v 1 取一帧，-vf scale 缩放，-q:v 质量。**需宿主装 ffmpeg 二进制**。
// Rust 的 spawn_blocking 在 Go 直接同步 exec（goroutine 内无所谓）。
package naobject

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// frameOutputPath 帧输出路径（对照 Rust frame_output_path / Java frameName 拼接）：
// video去后缀 + vf.Extension + "." + vf.Format。
// 与 ffmpeg 实际写出的路径一致，故 S3 视频分支可据此**复用 NFS 已取好的帧**（不重取）。
func frameOutputPath(videoPath string, vf *VideoFrame) string {
	stem := videoPath
	if i := strings.LastIndexByte(videoPath, '.'); i >= 0 {
		stem = videoPath[:i]
	}
	return fmt.Sprintf("%s%s.%s", stem, vf.Extension, vf.Format)
}

// frameToPic 从 videoPath 取一帧写出，返回输出图片路径。对照 Rust frame_to_pic / Java frameToPic。
func frameToPic(ctx context.Context, videoPath string, vf *VideoFrame) (string, error) {
	out := frameOutputPath(videoPath, vf)

	args := []string{"-y"}
	// time<=0 取首帧（不 seek）；否则按 ms→s 定位（seek 放 -i 前更快）。
	if vf.Time > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.3f", float64(vf.Time)/1000.0))
	}
	args = append(args, "-i", videoPath)
	args = append(args, "-frames:v", "1")

	// 缩放（对照 Java ImageUtils.compress 的 keepAspectRatio 语义）：
	if vf.Width > 0 || vf.Height > 0 {
		var scale string
		keep := vf.KeepAspectRatio == nil || *vf.KeepAspectRatio // 默认 nil/true → 保持比例
		switch {
		case vf.Width > 0 && vf.Height > 0 && !keep:
			// 两维都给 + 不保持比例 → 拉伸到精确 w×h（对照 resize_exact）。
			scale = fmt.Sprintf("scale=%d:%d", vf.Width, vf.Height)
		case vf.Width > 0 && vf.Height > 0:
			// 两维都给 + 保持比例 → 贴框内缩放、保比例（对照 resize / Fit）。
			scale = fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease", vf.Width, vf.Height)
		case vf.Width > 0:
			// 只给一维 → 另一维 -1 自适应（天然保比例）。
			scale = fmt.Sprintf("scale=%d:-1", vf.Width)
		default: // vf.Height > 0
			scale = fmt.Sprintf("scale=-1:%d", vf.Height)
		}
		args = append(args, "-vf", scale)
	}

	// 质量（有损格式）：comp_size 1.0→最优 q=2，趋 0→q=31（线性，对照 Rust / outputQuality 单调）。
	if vf.CompSize > 0.0 && vf.CompSize < 1.0 {
		q := int(math.Round(2.0 + (1.0-float64(vf.CompSize))*29.0))
		args = append(args, "-q:v", fmt.Sprintf("%d", q))
	}
	args = append(args, out)

	// 同步 exec（Rust 的 spawn_blocking 在 Go 不需要：调用方若想异步可自行 goroutine 包裹）。
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	if err := cmd.Run(); err != nil {
		return "", ioErr("ffmpeg run: %v", err)
	}
	if _, err := os.Stat(out); err != nil {
		return "", backendErr("ffmpeg 取帧未产出: %s", out)
	}
	return out, nil
}

// ==================== S3 视频路径（对照 Rust video.rs 的 s3_* / Java NasaAwsS3 upload/merge 视频分支）====================

// s3UploadWithFrames S3 upload_param 的视频分支：NFS 落本地 → 传视频 → 逐帧取+传 → 删本地。
// 对照 Rust s3_upload_with_frames。
func s3UploadWithFrames(ctx context.Context, s3 *NasaAwsS3, p UploadParam) (string, error) {
	nfs := s3.nfs
	var delFiles []string

	// 1. 视频写本地 NFS（NFS 内部 video 分支会顺便取帧落盘）。
	relative, err := nfs.UploadParam(ctx, p)
	if err != nil {
		return "", err
	}
	nfsVideo := p.PrefixPath + relative
	delFiles = append(delFiles, nfsVideo)

	// 2~4. 传视频 + 逐帧传。**视频中转 defer 删本地**：无论成败先删本地临时文件再返回结果。
	// 返回值用 **S3 视频对象路径**（对照 Java relativePath 被 S3 路径覆盖），不是 NFS 本地相对路径；
	// 帧图片上传失败**必须传播**（对照 Java 抛异常），不静默吞。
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
	// 复用 NFS 已取好的帧（不重跑 ffmpeg）。
	for i := range p.VideoFrames {
		framePath := frameOutputPath(nfsVideo, &p.VideoFrames[i])
		delFiles = append(delFiles, framePath) // 无论上传成败都清理本地帧文件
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

// s3MergeFrames S3 chunk_merge 的视频分支：拼流→NFS→取帧→回传→删本地。对照 Rust s3_merge_frames。
func s3MergeFrames(ctx context.Context, s3 *NasaAwsS3, p UploadParam, key string, parts []partETag) error {
	cfg := &s3.config
	s3cfg := &s3.s3
	store := s3.store
	nfs := s3.nfs
	filename := p.Filename

	// 拼接各分片数据（redis _data 或 盘）。分片缺失/读失败**必须报错**，不拼空字节（会拼出损坏视频）。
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
			b, err := os.ReadFile(filepath.Join(s3cfg.ChunkPath, fmt.Sprintf("%s%d", filename, pe.number)))
			if err != nil {
				return ioErr("读取盘暂存分片: %v", err)
			}
			data = b
		}
		buf = append(buf, data...)
	}

	// 合并视频时刻路径（对照 Java：postfixPath = "/" + date yyyy/MM）。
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

	// 1. 视频存本地 NFS。
	relative, err := nfs.Upload(ctx, buf, fnOnly, p.PrefixPath, postfixPath, prefixName)
	if err != nil {
		return err
	}
	videoFile := p.PrefixPath + relative

	// 2. 取帧 + 3. 回传 + 4. 删图。帧读取/上传失败**必须传播**（对照 Java 抛异常）。
	// 5. 删本地视频（无论成败，defer 保障）。
	defer func() { _ = os.Remove(videoFile) }()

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

func fileName(path string) string {
	if i := strings.LastIndexByte(path, '/'); i >= 0 {
		return path[i+1:]
	}
	return path
}

func stripExt(name string) string {
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		return name[:i]
	}
	return name
}
