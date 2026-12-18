package naimg

import (
	"image"
	"image/color"
	"image/color/palette"
	"image/draw"

	"github.com/disintegration/imaging"
)

// gifFrame 业务作用：把单帧透明度映射到 GIF 的唯一透明索引，颜色数允许时逐色保真。
// 参数说明：
// - img：通过尺寸和像素预算检查的输出帧。
// 返回：不透明帧沿用标准编码路径，含透明度的帧按零透明、非零不透明生成调色板或直通颜色。
func gifFrame(img image.Image) image.Image {
	if source, ok := img.(interface{ Opaque() bool }); ok && source.Opaque() {
		return img
	}
	// 先取非预乘颜色再折叠透明度，避免半透明像素转为不透明时变暗。
	src := imaging.Clone(img)
	hasTransparent := false
	for i := 3; i < len(src.Pix); i += 4 {
		if src.Pix[i] == 0 {
			hasTransparent = true
		} else {
			src.Pix[i] = 255
		}
	}
	if !hasTransparent {
		return src
	}

	// 索引 0 专用于透明像素，隐藏的 RGB 不占色位，也不会与不透明黑色合并。
	out := image.NewPaletted(src.Bounds(), color.Palette{color.Transparent})
	indices := make(map[color.NRGBA]uint8)
	for i := range out.Pix {
		pos := 4 * i
		if src.Pix[pos+3] == 0 {
			continue
		}
		c := color.NRGBA{
			R: src.Pix[pos],
			G: src.Pix[pos+1],
			B: src.Pix[pos+2],
			A: 255,
		}
		index, known := indices[c]
		if !known {
			if len(out.Palette) == 256 {
				quantizeTransparentGIF(out, src)
				return out
			}
			index = uint8(len(out.Palette))
			indices[c] = index
			out.Palette = append(out.Palette, c)
		}
		out.Pix[i] = index
	}
	return out
}

// quantizeTransparentGIF 业务作用：在超出 GIF 色数时单独量化可见颜色，防止误差扩散更改透明区域。
// 参数说明：
// - dst：与源帧同尺寸的连续索引缓冲区。
// - src：透明度已归一为 0 或 255 的连续直通颜色。
// 返回：覆盖目标帧的全部索引，保留黑白两端并将最后一个色位留给透明像素。
func quantizeTransparentGIF(dst *image.Paletted, src *image.NRGBA) {
	dst.Palette = append(color.Palette{palette.Plan9[0]}, palette.Plan9[2:]...)
	draw.FloydSteinberg.Draw(dst, dst.Bounds(), src, src.Bounds().Min)
	// 量化期间只允许选择不透明色，完成后按原始掩码指定透明索引。
	dst.Palette = append(dst.Palette, color.Transparent)
	for i := range dst.Pix {
		if src.Pix[4*i+3] == 0 {
			dst.Pix[i] = 255
		}
	}
}
