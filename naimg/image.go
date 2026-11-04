// Package naimg 提供内存图片的压缩、尺寸调整与格式编码。
// 参数校验不等于完整的资源预算；处理不可信输入时，使用方仍需约束字节量和解码尺寸。
package naimg

import (
	"bytes"
	"fmt"
	stdimage "image" // 标准库 image，别名避免与本包同名
	"image/gif"
	"image/jpeg"
	"image/png"
	"math"

	"github.com/disintegration/imaging"
)

// Filter 缩放重采样过滤器（默认 Lanczos，接近 thumbnailator 默认的高质量重采样）。
// 5 种与 Rust Filter 枚举一一对应。
type Filter int

const (
	// FilterLanczos3 高质量 Lanczos（默认；零值即此，对齐 Rust #[default] Lanczos3）。
	FilterLanczos3 Filter = iota
	// FilterNearest 最近邻（最快、质量最低）。
	FilterNearest
	// FilterTriangle 三角/线性插值。
	FilterTriangle
	// FilterCatmullRom Catmull-Rom 三次插值。
	FilterCatmullRom
	// FilterGaussian 高斯。
	FilterGaussian
)

// toImaging 把本包 Filter 映射到 imaging.ResampleFilter。
// 说明：Rust 的 Triangle 对应线性插值，imaging 中即 Linear。
func (f Filter) toImaging() imaging.ResampleFilter {
	switch f {
	case FilterNearest:
		return imaging.NearestNeighbor
	case FilterTriangle:
		return imaging.Linear
	case FilterCatmullRom:
		return imaging.CatmullRom
	case FilterGaussian:
		return imaging.Gaussian
	case FilterLanczos3:
		return imaging.Lanczos
	default:
		// 未知值兜底为默认 Lanczos（地道 Go：枚举越界不 panic）。
		return imaging.Lanczos
	}
}

// CompressOpts 压缩选项（对照 thumbnailator builder 的可选链）。
// 零值 = 不缩放、不设质量、Lanczos 过滤器。
//
// 可选字段用指针表达「无（nil）」与「显式给出零值」的区别，对齐 Rust 的 Option<T>：
// 例如 Quality=指向 0.0 表示显式要求最低质量，而 nil 表示不设质量（用编码器默认）。
type CompressOpts struct {
	// Quality outputQuality，0.0–1.0，【仅 JPEG】；nil = 编码器默认（85）。
	Quality *float64
	// Scale 等比缩放比例（0–1 缩小，>1 放大）。与 Width/Height 互斥，后者优先。nil = 不按比例缩放。
	Scale *float64
	// Width 目标宽（像素）。nil = 未指定。
	Width *int
	// Height 目标高（像素）。nil = 未指定。
	Height *int
	// KeepAspectRatio 仅 Width&&Height 同时给时有意义：
	//   指向 false → 强制拉伸（imaging.Resize）；指向 true / nil → 保持比例贴框（imaging.Fit）。
	KeepAspectRatio *bool
	// Filter 重采样过滤器（零值 FilterLanczos3）。
	Filter Filter
}

// ErrorKind 错误分类，对齐 Rust ImageError 的四个变体。
type ErrorKind int

const (
	// KindDecode 解码输入失败（格式不识别 / 数据损坏）。
	KindDecode ErrorKind = iota
	// KindEncode 编码输出失败。
	KindEncode
	// KindUnsupported 不支持的操作 / 格式。
	KindUnsupported
	// KindInvalidArgument 非法参数（fail-fast：scale<=0 / width|height==0 / quality 越界）。
	KindInvalidArgument
)

// ImageError 图片压缩错误，携带分类 Kind 与详细信息 Msg。
type ImageError struct {
	Kind ErrorKind
	Msg  string
}

// Error 实现 error 接口；前缀对齐 Rust ImageError 的 Display 文案。
func (e *ImageError) Error() string {
	switch e.Kind {
	case KindDecode:
		return "image decode error: " + e.Msg
	case KindEncode:
		return "image encode error: " + e.Msg
	case KindUnsupported:
		return "unsupported: " + e.Msg
	case KindInvalidArgument:
		return "invalid argument: " + e.Msg
	default:
		return "image error: " + e.Msg
	}
}

// 内部构造各类错误的小工具，保持调用点简洁。返回标准 error 接口，规避 typed nil interface 隐患。
func decodeErr(format string, a ...any) error {
	return &ImageError{Kind: KindDecode, Msg: fmt.Sprintf(format, a...)}
}
func encodeErr(format string, a ...any) error {
	return &ImageError{Kind: KindEncode, Msg: fmt.Sprintf(format, a...)}
}
func unsupportedErr(format string, a ...any) error {
	return &ImageError{Kind: KindUnsupported, Msg: fmt.Sprintf(format, a...)}
}
func invalidArgErr(format string, a ...any) error {
	return &ImageError{Kind: KindInvalidArgument, Msg: fmt.Sprintf(format, a...)}
}

// Compress 主入口：字节入 → 字节出。
//
// format="" 保留输入格式（对照 oss 主路径），否则按 format 显式覆盖。
// 支持的 format（小写）："jpeg"/"jpg"、"png"、"gif"。
//
// 缩放规则（对齐 Rust）：Width&&Height 优先，否则 Scale，都无则不缩放。
func Compress(data []byte, opts CompressOpts, format string) ([]byte, error) {
	// 第一步：参数 fail-fast 校验（非法即报错，不静默修正）。
	if err := validateOpts(&opts); err != nil {
		return nil, err
	}

	// 第二步：解码输入，同时拿到输入格式字符串（用于「保留输入格式」）。
	img, inFormat, err := stdimage.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, decodeErr("decode: %v", err)
	}

	// 第三步：确定输出格式。format="" → 保留输入格式；否则用显式覆盖值并归一化。
	outFormat := inFormat
	if format != "" {
		outFormat = format
	}

	// 第四步：按 opts 缩放（可能 no-op）。
	resized := resize(img, &opts)

	// 第五步：按目标格式编码（JPEG 时应用 quality）。
	return encode(resized, outFormat, opts.Quality)
}

// CompressScale 便捷封装：质量 + 等比缩放（对照 Rust compress_scale / Java compress(is, compSize, scale, os)）。
// quality 直接给 float64（非指针），始终设置。
func CompressScale(data []byte, quality float64, scale float64, format string) ([]byte, error) {
	q := quality
	s := scale
	opts := CompressOpts{
		Quality: &q,
		Scale:   &s,
	}
	return Compress(data, opts, format)
}

// CompressSize 便捷封装：质量 + 定宽高 + keepAspect（对照 Rust compress_size /
// Java compress(is, compSize, width, height, keepAspectRatio, os)）。
// quality 为可选指针（nil = 不设质量，用编码器默认）。
func CompressSize(data []byte, quality *float64, width, height int, keepAspect *bool, format string) ([]byte, error) {
	w := width
	h := height
	opts := CompressOpts{
		Quality:         quality,
		Width:           &w,
		Height:          &h,
		KeepAspectRatio: keepAspect,
	}
	return Compress(data, opts, format)
}

// ==================== 内部 ====================

// validateOpts 参数校验，对齐 thumbnailator 的 fail-fast（非法参数不静默修正）。
//   - Quality：非 nil 时须有限且 ∈ [0.0, 1.0]（0.0 合法，JPEG 编码器侧会落到最低质量 1）。
//   - Scale  ：非 nil 时须有限且 > 0（1.0 合法 = no-op）。
//   - Width/Height：显式给出时须 > 0（对 0 报错，对齐 Java size(w,h) 的 <=0 抛异常）。
func validateOpts(opts *CompressOpts) error {
	if opts.Quality != nil {
		q := *opts.Quality
		if math.IsNaN(q) || math.IsInf(q, 0) || q < 0.0 || q > 1.0 {
			return invalidArgErr("quality must be in 0.0..=1.0, got %v", q)
		}
	}
	if opts.Scale != nil {
		s := *opts.Scale
		if math.IsNaN(s) || math.IsInf(s, 0) || s <= 0.0 {
			return invalidArgErr("scale must be > 0, got %v", s)
		}
	}
	if opts.Width != nil && *opts.Width <= 0 {
		return invalidArgErr("width must be > 0")
	}
	if opts.Height != nil && *opts.Height <= 0 {
		return invalidArgErr("height must be > 0")
	}
	return nil
}

// resize 按 opts 缩放图片：Width&&Height 优先，否则 Scale，都无则原样返回。
func resize(img stdimage.Image, opts *CompressOpts) stdimage.Image {
	filter := opts.Filter.toImaging()

	// size 分支：Width/Height 同时给出（已由 validateOpts 保证 > 0）。
	if opts.Width != nil && opts.Height != nil {
		tw, th := *opts.Width, *opts.Height
		// keepAspectRatio=指向 false → 强制拉伸；否则（true / nil）保持比例贴框。
		if opts.KeepAspectRatio != nil && !*opts.KeepAspectRatio {
			if fast := fastResize(img, tw, th, opts.Filter); fast != nil {
				return fast
			}
			return imaging.Resize(img, tw, th, filter) // 拉伸到精确 w×h
		}
		// 保持比例贴框 (Fit)
		b := img.Bounds()
		srcW, srcH := b.Dx(), b.Dy()
		if srcW > 0 && srcH > 0 {
			scale := math.Min(float64(tw)/float64(srcW), float64(th)/float64(srcH))
			if scale < 1.0 {
				nw := int(math.Round(float64(srcW) * scale))
				nh := int(math.Round(float64(srcH) * scale))
				if fast := fastResize(img, nw, nh, opts.Filter); fast != nil {
					return fast
				}
			} else {
				return img // Fit 不需要放大，原样返回即可
			}
		}
		return imaging.Fit(img, tw, th, filter) // 保持比例，缩到贴入 w×h 框内
	}

	// scale 分支：等比缩放（已由 validateOpts 保证 > 0）。
	if opts.Scale != nil {
		scale := *opts.Scale
		if scale == 1.0 {
			return img // 1.0 为 no-op，避免无谓重采样
		}
		b := img.Bounds()
		// (w*s, h*s) round，最小 1 像素，两维同比例 → 等比无变形。
		nw := int(math.Max(math.Round(float64(b.Dx())*scale), 1))
		nh := int(math.Max(math.Round(float64(b.Dy())*scale), 1))
		if fast := fastResize(img, nw, nh, opts.Filter); fast != nil {
			return fast
		}
		return imaging.Resize(img, nw, nh, filter)
	}

	// 都无：不缩放。
	return img
}

// fastResize 针对常见内存图片类型（*stdimage.RGBA、*stdimage.NRGBA）提供快速的 NearestNeighbor 零分配缩放快路径，
// 避开了 disintegration/imaging 内部复杂的并行协程调度分配开销。
func fastResize(img stdimage.Image, w, h int, filter Filter) stdimage.Image {
	if filter != FilterNearest {
		return nil
	}
	if w <= 0 || h <= 0 {
		return nil
	}

	switch src := img.(type) {
	case *stdimage.RGBA:
		b := src.Bounds()
		srcW, srcH := b.Dx(), b.Dy()
		if srcW <= 0 || srcH <= 0 {
			return nil
		}
		dst := stdimage.NewRGBA(stdimage.Rect(0, 0, w, h))
		for y := 0; y < h; y++ {
			srcY := (y * srcH) / h
			srcRowOffset := srcY * src.Stride
			dstRowOffset := y * dst.Stride
			for x := 0; x < w; x++ {
				srcX := (x * srcW) / w
				srcIdx := srcRowOffset + srcX*4
				dstIdx := dstRowOffset + x*4
				copy(dst.Pix[dstIdx:dstIdx+4], src.Pix[srcIdx:srcIdx+4])
			}
		}
		return dst

	case *stdimage.NRGBA:
		b := src.Bounds()
		srcW, srcH := b.Dx(), b.Dy()
		if srcW <= 0 || srcH <= 0 {
			return nil
		}
		dst := stdimage.NewNRGBA(stdimage.Rect(0, 0, w, h))
		for y := 0; y < h; y++ {
			srcY := (y * srcH) / h
			srcRowOffset := srcY * src.Stride
			dstRowOffset := y * dst.Stride
			for x := 0; x < w; x++ {
				srcX := (x * srcW) / w
				srcIdx := srcRowOffset + srcX*4
				dstIdx := dstRowOffset + x*4
				copy(dst.Pix[dstIdx:dstIdx+4], src.Pix[srcIdx:srcIdx+4])
			}
		}
		return dst

	case *stdimage.YCbCr:
		b := src.Bounds()
		srcW, srcH := b.Dx(), b.Dy()
		if srcW <= 0 || srcH <= 0 {
			return nil
		}
		dst := stdimage.NewYCbCr(stdimage.Rect(0, 0, w, h), src.SubsampleRatio)
		for y := 0; y < h; y++ {
			srcY := (y * srcH) / h
			for x := 0; x < w; x++ {
				srcX := (x * srcW) / w

				srcYIdx := src.YOffset(srcX+b.Min.X, srcY+b.Min.Y)
				srcCIdx := src.COffset(srcX+b.Min.X, srcY+b.Min.Y)

				dstYIdx := dst.YOffset(x, y)
				dstCIdx := dst.COffset(x, y)

				dst.Y[dstYIdx] = src.Y[srcYIdx]
				dst.Cb[dstCIdx] = src.Cb[srcCIdx]
				dst.Cr[dstCIdx] = src.Cr[srcCIdx]
			}
		}
		return dst
	}

	return nil
}

// encode 按目标格式编码图片。
//   - JPEG：quality 生效；q*100 round 后 clamp[1,100]（nil → 默认 85）。
//   - PNG/GIF：忽略 quality（同 thumbnailator），按格式默认编码。
//   - 其它格式：返回 Unsupported 错误。
func encode(img stdimage.Image, format string, quality *float64) ([]byte, error) {
	var buf bytes.Buffer

	switch normalizeFormat(format) {
	case "jpeg":
		// JPEG 质量：nil → 85；否则 q*100 round 后 clamp[1,100]。
		// 0.0 合法但 JPEG 编码器不接受 0，clamp 把它落到最低质量 1。
		q := 85
		if quality != nil {
			q = clampInt(int(math.Round(*quality*100.0)), 1, 100)
		}
		// 标准库 jpeg.Encode 接受任意 image.Image（内部按需转 YCbCr），无需手动转 RGB。
		if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: q}); err != nil {
			return nil, encodeErr("jpeg: %v", err)
		}
	case "png":
		// PNG：无损，忽略 quality。
		if err := png.Encode(&buf, img); err != nil {
			return nil, encodeErr("png: %v", err)
		}
	case "gif":
		// GIF：调色板量化，忽略 quality。
		if err := gif.Encode(&buf, img, nil); err != nil {
			return nil, encodeErr("gif: %v", err)
		}
	default:
		return nil, unsupportedErr("output format %q (supported: jpeg/jpg, png, gif)", format)
	}

	return buf.Bytes(), nil
}

// normalizeFormat 归一化格式字符串：jpg → jpeg，其余原样小写。
// stdimage.Decode 对 JPEG 返回的格式名即 "jpeg"，显式覆盖时容许 "jpg"。
func normalizeFormat(format string) string {
	switch format {
	case "jpg", "jpeg":
		return "jpeg"
	default:
		return format
	}
}

// clampInt 把 v 夹到 [lo, hi]。
func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
