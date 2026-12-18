// Package naimg 提供内存图片的压缩、尺寸调整与格式编码。
// 输入字节、声明像素和实际缩放目标均有固定预算；宿主负责调用并发和处理时长。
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

const (
	maxInputBytes   = 128 << 20
	maxInputPixels  = 100_000_000
	maxOutputPixels = 100_000_000
)

// Filter 缩放重采样过滤器（默认 Lanczos）。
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

// toImaging 业务作用：将公开重采样配置转换为实际缩放路径使用的过滤器。
// 参数说明: 无。
// 返回：对应过滤器，未识别枚举按默认的 Lanczos 处理。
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

// CompressOpts 压缩选项。
// 零值 = 不缩放、不设质量、Lanczos 过滤器。
//
// 可选字段用指针表达「无（nil）」与「显式给出零值」的区别，对齐 Rust 的 Option<T>：
// 例如 Quality=指向 0.0 表示显式要求最低质量，而 nil 表示不设质量（用编码器默认）。
type CompressOpts struct {
	// Quality outputQuality，0.0–1.0，【仅 JPEG】；nil = 编码器默认（85）。
	Quality *float64
	// Scale 等比缩放比例（小于 1 缩小，大于 1 放大）。任一目标尺寸优先。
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

// Error 业务作用：向调用方提供可区分的图片处理失败类别。
// 参数说明: 无。
// 返回：稳定类别前缀及对应错误详情。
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

// decodeErr 业务作用：报告输入图片识别、解码或输入预算拒绝。
// 参数说明：
// - format：错误的诊断格式。
// - a：诊断格式引用的实际值。
// 返回：可判定为 KindDecode 的错误。
func decodeErr(format string, a ...any) error {
	return &ImageError{
		Kind: KindDecode,
		Msg:  fmt.Sprintf(format, a...),
	}
}

// encodeErr 业务作用：报告无法产生完整的目标编码字节。
// 参数说明：
// - format：错误的诊断格式。
// - a：诊断格式引用的实际值。
// 返回：可判定为 KindEncode 的错误。
func encodeErr(format string, a ...any) error {
	return &ImageError{
		Kind: KindEncode,
		Msg:  fmt.Sprintf(format, a...),
	}
}

// unsupportedErr 业务作用：报告当前组件没有提供请求的图片编码方式。
// 参数说明：
// - format：错误的诊断格式。
// - a：诊断格式引用的实际值。
// 返回：可判定为 KindUnsupported 的错误。
func unsupportedErr(format string, a ...any) error {
	return &ImageError{
		Kind: KindUnsupported,
		Msg:  fmt.Sprintf(format, a...),
	}
}

// invalidArgErr 业务作用：报告无法按选定质量、比例或目标尺寸处理的业务请求。
// 参数说明：
// - format：错误的诊断格式。
// - a：诊断格式引用的实际值。
// 返回：可判定为 KindInvalidArgument 的错误。
func invalidArgErr(format string, a ...any) error {
	return &ImageError{
		Kind: KindInvalidArgument,
		Msg:  fmt.Sprintf(format, a...),
	}
}

// Compress 业务作用：按原图片比例或显式尺寸缩放，并在输出预算内重新编码。
// 参数说明：
// - data：输入图片的实际编码字节。
// - opts：质量、目标尺寸、比例及重采样方式。
// - format：目标格式，空值沿用输入格式；支持 JPEG、PNG、GIF、BMP、TIFF、WebP、ICO、PNM、QOI 和 TGA。
// 返回：完整编码图片；参数、像素容量、解码或编码失败时返回错误。
func Compress(data []byte, opts CompressOpts, format string) ([]byte, error) {
	if err := validateOpts(&opts); err != nil {
		return nil, err
	}

	img, inFormat, err := decodeInput(data)
	if err != nil {
		return nil, err
	}

	// 缺省沿用输入编码，避免对无损来源意外施加 JPEG 压缩。
	outFormat := inFormat
	if format != "" {
		outFormat = format
	}

	// 申请像素缓冲之前核对实际输出范围，避免算术溢出后把超限值传给重采样器。
	bounds := img.Bounds()
	width, height, err := resizeDimensions(bounds.Dx(), bounds.Dy(), &opts)
	if err != nil {
		return nil, err
	}
	// 编码头的维度字段可能比像素预算更窄，先拒绝无法表示的尺寸再申请缩放缓冲。
	if err := checkOutputDimensions(normalizeFormat(outFormat), width, height); err != nil {
		return nil, err
	}
	if width != bounds.Dx() || height != bounds.Dy() {
		if fast := fastResize(img, width, height, opts.Filter); fast != nil {
			img = fast
		} else {
			img = imaging.Resize(img, width, height, opts.Filter.toImaging())
		}
	}

	return encode(img, outFormat, opts.Quality)
}

// decodeInput 业务作用：在解码器分配正文像素前检查原编码字节及声明范围。
// 参数说明：
// - data：当前请求提交的完整编码材料。
// 返回：实际图片及格式；超过输入额度、无法识别或实际像素不符合预算时失败。
func decodeInput(data []byte) (stdimage.Image, string, error) {
	if len(data) > maxInputBytes {
		return nil, "", decodeErr("input byte budget exceeded")
	}
	if bytes.HasPrefix(data, []byte("qoif")) {
		img, err := decodeQOI(data)
		return img, "qoi", err
	}
	if bytes.HasPrefix(data, []byte{0, 0, 1, 0}) {
		// 图标目录引用的每段数据必须先落在原输入内，避免解码器按伪造长度分配。
		if err := checkIconDirectory(data); err != nil {
			return nil, "", err
		}
	}
	data = explicitTIFFAlpha(data)
	config, format, err := stdimage.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		// TGA 没有固定文件头。只有其它格式均不匹配时才按完整 TGA 头判定。
		if err == stdimage.ErrFormat && isTGA(data) {
			img, err := decodeTGA(data)
			return img, "tga", err
		}
		return nil, "", decodeErr("decode config: %v", err)
	}
	// 先拒绝超限的声明，再让解码器取得实际像素空间。输出缩小无法减少这一步的源分配。
	if !fitsImagePixels(config.Width, config.Height, maxInputPixels) {
		return nil, "", decodeErr("input pixel budget exceeded")
	}
	img, actualFormat, err := stdimage.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, "", decodeErr("decode: %v", err)
	}
	bounds := img.Bounds()
	if actualFormat != format || !fitsImagePixels(bounds.Dx(), bounds.Dy(), maxInputPixels) {
		return nil, "", decodeErr("decoded input format or pixel budget mismatch")
	}
	return img, actualFormat, nil
}

// fitsImagePixels 业务作用：用不会因两边相乘而溢出的方式检查像素预算。
// 参数说明：
// - width：需核对的图片宽度。
// - height：需核对的图片高度。
// - limit：当前输入或输出总像素上限。
// 返回：有正宽高且总像素在额度内时为真。
func fitsImagePixels(width, height, limit int) bool {
	return width > 0 && height > 0 && width <= limit/height
}

// CompressScale 业务作用：以明确质量和原比例产生重新编码的图片。
// 参数说明：
// - data：输入图片编码字节。
// - quality：有限的 JPEG 质量比例。
// - scale：原图缩放比例。
// - format：目标编码格式，空值沿用原格式。
// 返回：在输入和输出预算内完成的图片，无法处理时返回错误。
func CompressScale(data []byte, quality float64, scale float64, format string) ([]byte, error) {
	q := quality
	s := scale
	opts := CompressOpts{
		Quality: &q,
		Scale:   &s,
	}
	return Compress(data, opts, format)
}

// CompressSize 业务作用：按明确目标宽高贴框或拉伸并编码图片。
// 参数说明：
// - data：输入图片编码字节。
// - quality：可选 JPEG 质量，缺省使用编码器默认值。
// - width：目标宽度。
// - height：目标高度。
// - keepAspect：是否保持原比例，缺省保持。
// - format：目标编码格式，空值沿用原格式。
// 返回：满足目标框及资源预算的编码图片；输入或选项不符时失败。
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

// validateOpts 业务作用：解码前拒绝无法产生合法图片的输出参数。
// 参数说明：
// - opts：本次图片处理的质量、尺寸与比例选项。
// 返回：有限的合法质量和比例、以及受像素预算约束的显式目标通过。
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
	if opts.Width != nil && (*opts.Width <= 0 || *opts.Width > maxOutputPixels) {
		return invalidArgErr("width outside the output pixel budget")
	}
	if opts.Height != nil && (*opts.Height <= 0 || *opts.Height > maxOutputPixels) {
		return invalidArgErr("height outside the output pixel budget")
	}
	if opts.Width != nil && opts.Height != nil && !fitsImagePixels(*opts.Width, *opts.Height, maxOutputPixels) {
		return invalidArgErr("requested size exceeds %d output pixels", maxOutputPixels)
	}
	return nil
}

// resizeDimensions 业务作用：从原尺寸及目标声明计算可实际分配的输出范围。
// 参数说明：
// - sourceWidth：已识别图片的原宽度。
// - sourceHeight：已识别图片的原高度。
// - opts：已确认的目标尺寸、比例和贴框规则。
// 返回：四舍五入后至少为一的有界输出尺寸。超过 1 亿像素时返回参数错误。
func resizeDimensions(sourceWidth, sourceHeight int, opts *CompressOpts) (int, int, error) {
	if sourceWidth <= 0 || sourceHeight <= 0 {
		return 0, 0, decodeErr("invalid source dimensions")
	}
	width, height := float64(sourceWidth), float64(sourceHeight)
	switch {
	case opts.Width != nil && opts.Height != nil:
		if opts.KeepAspectRatio != nil && !*opts.KeepAspectRatio {
			return *opts.Width, *opts.Height, nil
		}
		scale := min(float64(*opts.Width)/width, float64(*opts.Height)/height)
		width, height = width*scale, height*scale
	case opts.Width != nil:
		height, width = height*float64(*opts.Width)/width, float64(*opts.Width)
	case opts.Height != nil:
		width, height = width*float64(*opts.Height)/height, float64(*opts.Height)
	case opts.Scale != nil:
		scale := *opts.Scale
		width, height = width*scale, height*scale
	}
	width, height = max(math.Round(width), 1), max(math.Round(height), 1)
	if width > maxOutputPixels || height > maxOutputPixels || !fitsImagePixels(int(width), int(height), maxOutputPixels) {
		return 0, 0, invalidArgErr("resize target exceeds %d output pixels", maxOutputPixels)
	}
	return int(width), int(height), nil
}

// fastResize 业务作用：在已核对尺寸后用最近邻处理常见像素布局，保留原颜色模型。
// 参数说明：
// - img：已解码的实际图像。
// - w：经过预算约束的输出宽度。
// - h：经过预算约束的输出高度。
// - filter：业务请求的重采样方式。
// 返回：直接重采样得到的图片；其它过滤器或格式返回 nil 交给通用路径。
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
			srcY := int(int64(y) * int64(srcH) / int64(h))
			srcRowOffset := srcY * src.Stride
			dstRowOffset := y * dst.Stride
			for x := 0; x < w; x++ {
				srcX := int(int64(x) * int64(srcW) / int64(w))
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
			srcY := int(int64(y) * int64(srcH) / int64(h))
			srcRowOffset := srcY * src.Stride
			dstRowOffset := y * dst.Stride
			for x := 0; x < w; x++ {
				srcX := int(int64(x) * int64(srcW) / int64(w))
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
			srcY := int(int64(y) * int64(srcH) / int64(h))
			for x := 0; x < w; x++ {
				srcX := int(int64(x) * int64(srcW) / int64(w))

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

// encode 业务作用：按调用方选定的格式与适用的质量设置发布完整编码。
// 参数说明：
// - img：已经符合目标像素预算的图像。
// - format：图片的目标格式。
// - quality：可选 JPEG 质量，PNG 和 GIF 沿用编码器配置。
// 返回：完整编码图片；格式未启用或编码失败时返回明确错误。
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
		// JPEG 不承载透明度，保留未预乘的颜色，避免半透明像素被默认合成到黑底。
		if source, ok := img.(interface{ Opaque() bool }); !ok || !source.Opaque() {
			rgb := imaging.Clone(img)
			for i := 3; i < len(rgb.Pix); i += 4 {
				rgb.Pix[i] = 255
			}
			img = rgb
		}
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
		if err := gif.Encode(&buf, gifFrame(img), nil); err != nil {
			return nil, encodeErr("gif: %v", err)
		}
	default:
		return encodeAdditional(img, normalizeFormat(format))
	}

	return buf.Bytes(), nil
}

// normalizeFormat 业务作用：统一可直接使用同一编码器的格式名。
// 参数说明：
// - format：公开请求或解码器返回的格式。
// 返回：返回规范格式名，未知值交给编码器拒绝。
func normalizeFormat(format string) string {
	switch format {
	case "jpg", "jpeg":
		return "jpeg"
	case "tif":
		return "tiff"
	case "pam", "ppm", "pgm", "pbm":
		return "pnm"
	default:
		return format
	}
}

// clampInt 业务作用：把调用方选择的比例投影到编码器允许的质量边界。
// 参数说明：
// - v：转换后的实际质量数值。
// - lo：编码器允许的最低质量。
// - hi：编码器允许的最高质量。
// 返回：编码器可接受的质量整数。
func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
