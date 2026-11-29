package naobject

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	_ "golang.org/x/image/webp"
)

const (
	maxVideoSourceBytes = 128 << 20
	maxVideoFrameBytes  = 16 << 20
	maxVideoProcesses   = 4
	maxVideoProcessTime = 30 * time.Second
)

var videoProcesses = make(chan struct{}, maxVideoProcesses)

type videoFrameOutput struct {
	data bytes.Buffer
}

// Write 业务作用：限制从 ffmpeg 实际读取的编码帧字节。
// 参数说明：
// - chunk：从该取帧进程管道刚读取的一段输出。
// 返回：预算内写入；越界时关闭读取路径并报告失败。
func (out *videoFrameOutput) Write(chunk []byte) (int, error) {
	if len(chunk) > maxVideoFrameBytes-out.data.Len() {
		return 0, chunkErr("视频派生帧输出超过字节上限")
	}
	return out.data.Write(chunk)
}

// videoInputDemuxer 业务作用：将允许的视频文件后缀绑定到固定容器解析器。
// 参数说明：
// - extension：实际输入定位的媒体扩展名。
// 返回：可安全用于固定 ffmpeg 参数的容器名；无支持容器时为空。
func videoInputDemuxer(extension string) string {
	switch strings.ToLower(extension) {
	case "mp4", "mov", "m4v", "3gp", "3g2":
		return "mov"
	case "mkv", "webm":
		return "matroska"
	case "avi":
		return "avi"
	case "mpeg", "mpg":
		return "mpeg"
	case "ts", "mts", "m2ts":
		return "mpegts"
	case "flv":
		return "flv"
	case "wmv", "asf":
		return "asf"
	case "ogv":
		return "ogg"
	default:
		return ""
	}
}

// runVideoFrame 业务作用：以固定本地文件描述符解码视频，并只保留有界且经验证的帧。
// 参数说明：
// - parent：本次业务的取消范围。
// - source：已确认的普通文件描述符。
// - extension：该视频原目标的后缀。
// - frame：已冻结的帧声明。
// 返回：实际进程结束、编码与像素符合要求后返回完整帧；超限或故障时拒绝发布。
func runVideoFrame(parent context.Context, source *os.File, extension string, frame *VideoFrame) ([]byte, error) {
	demuxer := videoInputDemuxer(extension)
	info, err := source.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxVideoSourceBytes {
		return nil, chunkErr("视频输入为空、不是普通文件或超过字节上限")
	}
	if demuxer == "" {
		return nil, chunkErr("视频源格式不支持取帧")
	}
	ctx, cancel := context.WithTimeout(parent, maxVideoProcessTime)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 额度绑定实际进程退出，容量用尽时拒绝新增进程及等待队列。
	select {
	case videoProcesses <- struct{}{}:
		defer func() {
			<-videoProcesses
		}()
	default:
		return nil, chunkErr("视频取帧进程达到并发上限")
	}

	format := frame.Format
	encoder := frame.Format
	switch frame.Format {
	case "jpg", "jpeg":
		format = "jpeg"
		encoder = "mjpeg"
	case "webp":
		encoder = "libwebp"
	}
	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-filter_threads", "1",
		"-protocol_whitelist", "fd", "-f", demuxer, "-threads", "1",
		"-max_pixels", strconv.Itoa(maxVideoFramePixels),
	}
	if demuxer == "mov" {
		args = append(args, "-enable_drefs", "0")
	}
	if frame.Time > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.3f", float64(frame.Time)/1000.0))
	}
	args = append(args, "-i", "fd:", "-map", "0:V:0", "-frames:v", "1", "-an", "-sn", "-dn")
	if filter := videoFrameScale(frame); filter != "" {
		args = append(args, "-vf", filter)
	}
	if frame.CompSize > 0 && frame.CompSize < 1 {
		q := int(math.Round(2 + (1-float64(frame.CompSize))*29))
		args = append(args, "-q:v", strconv.Itoa(q))
	}
	args = append(args, "-threads", "1", "-c:v", encoder, "-f", "image2pipe", "pipe:1")

	// 子进程只收到已打开的普通文件和受限 stdout，媒体内容不能为它指定其它协议或输出路径。
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	output := &videoFrameOutput{}
	cmd.Stdin = source
	cmd.Stdout = output
	cmd.WaitDelay = 2 * time.Second
	configureVideoCommand(cmd)
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ioErr("ffmpeg 取帧失败: %v", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	config, decoded, err := image.DecodeConfig(bytes.NewReader(output.data.Bytes()))
	if err != nil || decoded != format || config.Width <= 0 || config.Height <= 0 ||
		config.Width > maxVideoFrameSide || config.Height > maxVideoFrameSide ||
		int64(config.Width)*int64(config.Height) > maxVideoFramePixels {
		return nil, chunkErr("ffmpeg 输出格式或实际像素超过受理范围")
	}
	return output.data.Bytes(), nil
}

// videoFrameScale 业务作用：从校验后的尺寸及纵横比生成固定语法的缩放过滤器。
// 参数说明：
// - frame：已冻结的请求尺寸和纵横比选择。
// 返回：用于单帧的缩放表达，未指定尺寸时为空。
func videoFrameScale(frame *VideoFrame) string {
	switch {
	case frame.Width > 0 && frame.Height > 0:
		if frame.KeepAspectRatio != nil && !*frame.KeepAspectRatio {
			return fmt.Sprintf("scale=%d:%d", frame.Width, frame.Height)
		}
		return fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease", frame.Width, frame.Height)
	case frame.Width > 0:
		// 单边声明仍需为按原比例推导出的另一边留出尺寸和像素边界。
		height := min(maxVideoFrameSide, maxVideoFramePixels/int(frame.Width))
		return fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease", frame.Width, height)
	case frame.Height > 0:
		width := min(maxVideoFrameSide, maxVideoFramePixels/int(frame.Height))
		return fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease", width, frame.Height)
	default:
		return ""
	}
}

// publishVideoFrame 业务作用：只在帧正文完整写入并同步后发布约定名称。
// 参数说明：
// - ctx：帧到达发布点前可撤销的期限。
// - root：本次视频原目录的物理句柄。
// - name：已经验证的帧名。
// - body：单个经验证的完整编码图像。
// 返回：独占帧文件发布后成功；先前同名帧及失败前的目录保持原状。
func publishVideoFrame(ctx context.Context, root *os.Root, name string, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	token, err := newNFSChunkToken()
	if err != nil {
		return err
	}
	stage := ".nasa-frame-" + token
	file, err := root.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return ioErr("创建派生帧暂存失败: %v", err)
	}
	defer root.Remove(stage)
	if _, err := file.Write(body); err != nil {
		_ = file.Close()
		return ioErr("写入派生帧暂存失败: %v", err)
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return ioErr("同步派生帧暂存失败: %v", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 任何其它同名文件都缺少本次授权，原帧和其它业务对象均不能被覆盖。
	if err := root.Link(stage, name); err != nil {
		return ioErr("独占发布派生帧失败: %v", err)
	}
	return nil
}
