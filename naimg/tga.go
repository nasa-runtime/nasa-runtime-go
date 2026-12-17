package naimg

import (
	"encoding/binary"
	"image"
	"image/color"
)

// isTGA 业务作用：仅接纳无调色板、无交错的灰度或真彩 TGA，避免无签名格式接管其它解码器。
// 参数说明：
// - data：其它已注册格式未识别的输入。
// 返回：文件头和像素类型匹配时允许进一步检查尺寸与数据包。
func isTGA(data []byte) bool {
	if len(data) < 18 || data[1] != 0 || data[17]&0xc0 != 0 {
		return false
	}
	switch data[2] {
	case 2, 10:
		return data[16] == 24 || data[16] == 32
	case 3, 11:
		return data[16] == 8 || data[16] == 16
	}
	return false
}

// decodeTGA 业务作用：按文件原点与游程还原单帧图片，避免损坏的包越过声明范围。
// 参数说明：
// - data：通过 TGA 头部识别的完整输入。
// 返回：按左上原点排列的像素，声明超限、包截断或越界时返回解码错误。
func decodeTGA(data []byte) (image.Image, error) {
	width := int(binary.LittleEndian.Uint16(data[12:]))
	height := int(binary.LittleEndian.Uint16(data[14:]))
	if !fitsImagePixels(width, height, maxInputPixels) {
		return nil, decodeErr("input pixel budget exceeded")
	}
	size := int(data[16] / 8)
	offset := 18 + int(data[0])
	rle := data[2]&8 != 0
	total := width * height
	// 原始包需要每个像素的字节，游程包至多展开 128 个像素，先排除不可能完整的输入。
	minimum := size * total
	if rle {
		minimum = (total + 127) / 128 * (size + 1)
	}
	if len(data)-offset < minimum {
		return nil, decodeErr("truncated TGA pixels")
	}
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	for pos := 0; pos < total; {
		count, repeat := 1, false
		if rle {
			if offset >= len(data) {
				return nil, decodeErr("truncated TGA packet")
			}
			count = int(data[offset]&127) + 1
			repeat = data[offset]&128 != 0
			offset++
		}
		if count > total-pos {
			return nil, decodeErr("TGA packet exceeds frame")
		}
		var pixel color.NRGBA
		for j := 0; j < count; j++ {
			if j == 0 || !repeat {
				if len(data)-offset < size {
					return nil, decodeErr("truncated TGA sample")
				}
				sample := data[offset : offset+size]
				offset += size
				pixel.A = 255
				if size <= 2 {
					pixel.R, pixel.G, pixel.B = sample[0], sample[0], sample[0]
				} else {
					pixel.R, pixel.G, pixel.B = sample[2], sample[1], sample[0]
				}
				if size == 2 || size == 4 {
					pixel.A = sample[size-1]
				}
			}
			x, y := pos%width, pos/width
			if data[17]&0x10 != 0 {
				x = width - 1 - x
			}
			if data[17]&0x20 == 0 {
				y = height - 1 - y
			}
			img.SetNRGBA(x, y, pixel)
			pos++
		}
	}
	return img, nil
}

// encodeTGA 业务作用：使用左上原点的 BGRA 直写格式，保留单帧方向和透明度。
// 参数说明：
// - img：已核对两边均能写入无符号 16 位字段的像素。
// 返回：无调色板的 32 位 TGA 正文。
func encodeTGA(img *image.NRGBA) []byte {
	data := make([]byte, 18+len(img.Pix))
	data[2], data[16], data[17] = 2, 32, 0x28
	binary.LittleEndian.PutUint16(data[12:], uint16(img.Rect.Dx()))
	binary.LittleEndian.PutUint16(data[14:], uint16(img.Rect.Dy()))
	writeBGRA(data[18:], img.Pix)
	return data
}
