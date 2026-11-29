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

// newNFSVideoCompletion 业务作用：按原主文件路径冻结同目录的全部派生目标。
// 参数说明：
// - relative：实际主文件相对路径。
// - frames：按原请求排序的合法派生声明。
// 返回：主文件和单帧目标均已明确的结果，发布状态由实际动作确认。
func newNFSVideoCompletion(relative string, frames []VideoFrame) *VideoCompletionError {
	return newVideoCompletion(relative, frames, func(frame *VideoFrame) string {
		return frameOutputPath(relative, frame)
	})
}

// publishNFSVideoFrames 业务作用：逐帧发布并更新单帧确认，保留已可见的结果。
// 参数说明：
// - ctx：整次派生的调用期限。
// - prefix：本次实际使用的宿主根。
// - frames：已经冻结的有序帧声明。
// - report：当前主文件和各派生路径的结果。
// 返回：全部帧确认时成功；首个失败后保留其状态及后续未执行帧。
func publishNFSVideoFrames(ctx context.Context, prefix string, frames []VideoFrame, report *VideoCompletionError) error {
	videoPath := prefix + report.Main.Path
	for i := range frames {
		path, err := frameToPic(ctx, videoPath, &frames[i])
		if err != nil {
			if path != "" {
				// 链接已可见但目录同步失败，保留原路径的待确认状态。
				report.Frames[i].State = VideoObjectUnknown
			}
			return err
		}
		report.Frames[i].State = VideoObjectConfirmed
	}
	return nil
}

// s3UploadWithFrames 业务作用：先在受控临时文件准备全部帧，再分别确认 S3 主对象和派生帧。
// 参数说明：
// - ctx：本地处理及远端上传的共同期限。
// - s3：当前主视频和派生帧所属的后端。
// - p：原视频、目标目录和派生帧列表。
// 返回：已确认的主视频路径；出站后失败提供原目标和逐帧证据。
func s3UploadWithFrames(ctx context.Context, s3 *NasaAwsS3, p UploadParam) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	source, releaseSource, err := openVideoScratch(p.PrefixPath)
	if err != nil {
		return "", err
	}
	defer releaseSource()
	if _, err := source.Write(p.Data); err != nil {
		return "", ioErr("写入单文件视频暂存失败: %v", err)
	}
	rendered, releaseFrames, err := openVideoScratch(p.PrefixPath)
	if err != nil {
		return "", err
	}
	defer releaseFrames()
	lengths := make([]int, len(p.VideoFrames))
	for i := range p.VideoFrames {
		body, err := decodeVideoFrameFromStart(ctx, source, p.Filename, &p.VideoFrames[i])
		if err != nil {
			return "", err
		}
		if _, err := rendered.Write(body); err != nil {
			return "", ioErr("写入单文件派生帧暂存失败: %v", err)
		}
		lengths[i] = len(body)
	}
	if _, err := rendered.Seek(0, io.SeekStart); err != nil {
		return "", ioErr("定位已准备的派生帧失败: %v", err)
	}
	mainKey := s3Key(p.PostfixPath, p.PrefixName, s3Ext(p.Filename))
	report := newS3VideoCompletion(mainKey, fileName(mainKey), p.PostfixPath, p.VideoFrames)
	// 本地准备确认之后才发布，主对象和各帧按原目标逐个记录真实结果。
	if err := publishS3VideoObject(ctx, s3, &report.Main, p.Data); err != nil {
		report.Cause = err
		return "", report
	}
	for i, size := range lengths {
		body := make([]byte, size)
		if _, err := io.ReadFull(rendered, body); err != nil {
			report.Cause = ioErr("读取已准备的派生帧失败: %v", err)
			return report.Main.Path, report
		}
		if err := publishS3VideoObject(ctx, s3, &report.Frames[i], body); err != nil {
			report.Cause = err
			return report.Main.Path, report
		}
	}
	return report.Main.Path, nil
}

// newS3VideoCompletion 业务作用：为原主视频和所有派生对象固定实际 S3 目标。
// 参数说明：
// - mainKey：已选定的原主对象 key。
// - sourceName：用于派生帧名称的主对象末段。
// - outputDir：该次派生固定使用的对象目录。
// - frames：已确认完整且有序的帧声明。
// 返回：原主对象和派生对象的相对路径及初始状态。
func newS3VideoCompletion(mainKey, sourceName, outputDir string, frames []VideoFrame) *VideoCompletionError {
	return newVideoCompletion(s3RelativePath(mainKey), frames, func(frame *VideoFrame) string {
		name := frameOutputPath(sourceName, frame)
		return s3RelativePath(s3Key(outputDir, stripExt(name), s3Ext(name)))
	})
}

// publishS3VideoObject 业务作用：按固定目标交付一个视频对象并保存它独立的确认状态。
// 参数说明：
// - ctx：该对象的出站期限。
// - s3：实际持有该 bucket 发布权的适配器。
// - receipt：已选目标和当前状态。
// - data：当地已取得的待传输正文。
// 返回：明确应答时记录已确认。远端调用失败保留原目标待查，本地失败保留未发送的事实。
func publishS3VideoObject(ctx context.Context, s3 *NasaAwsS3, receipt *VideoObjectReceipt, data []byte) error {
	body, err := s3.prepareObjectBody(s3Ext(receipt.Path), data)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 在写请求出站前固定未知责任，只有同一次成功应答才能推进到已确认。
	receipt.State = VideoObjectUnknown
	if err := s3.putObject(ctx, stripLeadingSlash(receipt.Path), body); err != nil {
		return err
	}
	receipt.State = VideoObjectConfirmed
	return nil
}

// decodeVideoFrameFromStart 业务作用：让每个请求的帧从同一个原视频起始位置独立定位。
// 参数说明：
// - ctx：读取和取帧的期限。
// - file：当前实际持有的原视频文件。
// - name：当初选定的原视频名称。
// - frame：该帧冻结的取帧时间及编码配置。
// 返回：实际已验证的编码帧，无法从原文件定位或解码时失败。
func decodeVideoFrameFromStart(ctx context.Context, file *os.File, name string, frame *VideoFrame) ([]byte, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, ioErr("重置原视频读取位置失败: %v", err)
	}
	return runVideoFrame(ctx, file, nfsExt(name), frame)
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
// - report：已确认主对象与预定派生目标。
// 返回：所有帧确认后成功；首个失败时保留已发布、未知与未发送状态。
func s3MergeFrames(ctx context.Context, s3 *NasaAwsS3, file *os.File, p UploadParam, report *VideoCompletionError) error {
	for i := range p.VideoFrames {
		data, err := decodeVideoFrameFromStart(ctx, file, p.Filename, &p.VideoFrames[i])
		if err != nil {
			return err
		}
		if err := publishS3VideoObject(ctx, s3, &report.Frames[i], data); err != nil {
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
