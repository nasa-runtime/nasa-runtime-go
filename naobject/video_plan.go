package naobject

import (
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	maxVideoFrames      = 16
	maxVideoFrameSide   = 8192
	maxVideoFramePixels = 32 << 20
	maxVideoFrameTime   = int64(24 * time.Hour / time.Millisecond)
	maxVideoFrameSuffix = 64
)

// planVideoFrames 业务作用：在创建主文件或不可逆合并前冻结完整的派生声明。
// 参数说明：
// - frames：从业务请求取得的帧顺序、名称和编码设置。
// 返回：独立的合法帧配置；超限、非法编码或同名输出时拒绝整个请求。
func planVideoFrames(frames []VideoFrame) ([]VideoFrame, error) {
	if len(frames) == 0 {
		return nil, nil
	}
	if len(frames) > maxVideoFrames {
		return nil, chunkErr("视频单次取帧数量超过上限")
	}
	plan := make([]VideoFrame, 0, len(frames))
	names := make(map[string]struct{}, len(frames))
	for _, frame := range frames {
		frame.Format = strings.ToLower(frame.Format)
		if frame.Format == "" {
			frame.Format = "png"
		}
		switch frame.Format {
		case "jpg", "jpeg", "png", "webp":
		default:
			return nil, chunkErr("视频派生帧编码无效")
		}
		if frame.Width < 0 || frame.Height < 0 ||
			frame.Width > maxVideoFrameSide || frame.Height > maxVideoFrameSide ||
			int64(frame.Width)*int64(frame.Height) > maxVideoFramePixels {
			return nil, chunkErr("视频派生帧尺寸超过范围")
		}
		if frame.Time > maxVideoFrameTime || math.IsNaN(float64(frame.CompSize)) ||
			frame.CompSize < 0 || frame.CompSize > 1 || !validVideoFrameSuffix(frame.Extension) {
			return nil, chunkErr("视频取帧时间、质量或文件后缀无效")
		}
		// 同名输出会覆盖先前帧或把不同派生责任合并为一个对象，必须整批拒绝。
		name := strings.ToLower(frame.Extension) + "." + frame.Format
		if _, exists := names[name]; exists {
			return nil, chunkErr("视频派生帧输出同名")
		}
		names[name] = struct{}{}
		if frame.KeepAspectRatio != nil {
			keep := *frame.KeepAspectRatio
			frame.KeepAspectRatio = &keep
		}
		plan = append(plan, frame)
	}
	return plan, nil
}

// validVideoFrameSuffix 业务作用：限制帧后缀的字符及长度，确保只形成单个文件名。
// 参数说明：
// - suffix：请求声明的文件名附加段，允许为空。
// 返回：没有路径语义、格式化占位或歧义点段时为真。
func validVideoFrameSuffix(suffix string) bool {
	if len(suffix) > maxVideoFrameSuffix || !utf8.ValidString(suffix) || strings.Contains(suffix, "..") {
		return false
	}
	for _, char := range suffix {
		if !unicode.IsLetter(char) && !unicode.IsNumber(char) && char != '-' && char != '_' && char != '.' {
			return false
		}
	}
	return true
}
