package naimg

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"image"

	"github.com/HugoSmits86/nativewebp"
	"github.com/disintegration/imaging"
	"github.com/sergeymakinen/go-ico"
	_ "github.com/spakin/netpbm"
	_ "golang.org/x/image/bmp"
	"golang.org/x/image/tiff"
)

// checkOutputDimensions 业务作用：防止编码尺寸被文件头截断，导致声明范围与实际像素不一致。
// 参数说明：
// - format：规范化的目标格式。
// - width：实际输出宽度。
// - height：实际输出高度。
// 返回：两边都在目标字段范围内时通过，超出时返回参数错误。
func checkOutputDimensions(format string, width, height int) error {
	limit := maxOutputPixels
	switch format {
	case "ico":
		limit = 256
	case "webp":
		limit = 1 << 14
	case "tga", "gif":
		limit = 65535
	case "jpeg":
		limit = 65534
	}
	if width > limit || height > limit {
		return invalidArgErr("%s dimensions exceed %d", format, limit)
	}
	return nil
}

// checkIconDirectory 业务作用：将图标目录中的资源引用约束到当前输入，防止越界读取或超额分配。
// 参数说明：
// - data：包含文件头、目录与各帧数据的完整 ICO。
// 返回：目录及所有帧的范围合法时通过，否则返回解码错误。
func checkIconDirectory(data []byte) error {
	if len(data) < 6 {
		return decodeErr("truncated icon header")
	}
	n := int(binary.LittleEndian.Uint16(data[4:]))
	end := 6 + n*16
	if n == 0 || end > len(data) {
		return decodeErr("invalid icon directory")
	}
	for i := 6; i < end; i += 16 {
		size := uint64(binary.LittleEndian.Uint32(data[i+8:]))
		offset := uint64(binary.LittleEndian.Uint32(data[i+12:]))
		if offset < uint64(end) || size < 8 || offset+size > uint64(len(data)) {
			return decodeErr("invalid icon payload")
		}
		frame := data[offset : offset+size]
		if !bytes.HasPrefix(frame, []byte("\x89PNG\r\n\x1a\n")) {
			header := binary.LittleEndian.Uint32(frame)
			if header < 12 || header > 124 || uint64(header) > size {
				return decodeErr("invalid icon bitmap header")
			}
		}
	}
	return nil
}

// encodeAdditional 业务作用：将已受尺寸约束的图片编码为单帧目标格式，保持透明通道独立于 JPEG 质量。
// 参数说明：
// - img：已完成缩放的像素。
// - format：规范化的输出格式。
// 返回：完整编码字节，未识别的格式或编码失败不交付部分正文。
func encodeAdditional(img image.Image, format string) ([]byte, error) {
	var buf bytes.Buffer
	var err error
	switch format {
	case "webp":
		err = nativewebp.Encode(&buf, img, nil)
	case "bmp":
		return encodeBitmap(imaging.Clone(img)), nil
	case "tiff":
		// TIFF 色表只携带 RGB。仅在用到透明索引时展开像素，保留原始透明度和未预乘颜色。
		if indexed, ok := img.(*image.Paletted); ok && !indexed.Opaque() {
			img = imaging.Clone(indexed)
		}
		err = tiff.Encode(&buf, img, nil)
	case "ico":
		err = ico.Encode(&buf, img)
	case "pnm":
		// PNM 采用 PAM 的直通 RGBA 元组，避免把透明像素隐式降为不透明 RGB。
		pixels := imaging.Clone(img)
		fmt.Fprintf(&buf, "P7\nWIDTH %d\nHEIGHT %d\nDEPTH 4\nMAXVAL 255\nTUPLTYPE RGB_ALPHA\nENDHDR\n", pixels.Rect.Dx(), pixels.Rect.Dy())
		buf.Write(pixels.Pix)
	case "tga":
		return encodeTGA(imaging.Clone(img)), nil
	case "qoi":
		return encodeQOI(imaging.Clone(img)), nil
	default:
		return nil, unsupportedErr("output format %q", format)
	}
	if err != nil {
		return nil, encodeErr("%s: %v", format, err)
	}
	return buf.Bytes(), nil
}
