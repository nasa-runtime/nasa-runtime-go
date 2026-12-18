package naimg

import (
	"encoding/binary"
	"image"
	"image/color"
)

// isTGA 业务作用：在带签名格式均不匹配时，按图像类型、色表和位宽识别非交错 TGA。
// 参数说明：
// - data：其它已注册格式未识别的输入。
// 返回：头部字段支持逐像素解码时允许继续核对尺寸、色表范围和数据包。
func isTGA(data []byte) bool {
	if len(data) < 18 || data[1] > 1 || data[17]&0xc0 != 0 {
		return false
	}
	if data[1] == 1 {
		switch data[7] {
		case 15, 16, 24, 32:
		default:
			return false
		}
	}
	switch data[2] {
	case 1, 9:
		return data[1] == 1 && (data[16] == 8 || data[16] == 16) && data[16] <= data[7]
	case 2, 10:
		return data[16] == 15 || data[16] == 16 || data[16] == 24 || data[16] == 32
	case 3, 11:
		return data[16] == 8 || data[16] == 16
	}
	return false
}

// tgaColor 业务作用：统一解读色表项和真彩色样本，五位通道按最近值扩展到八位。
// 参数说明：
// - sample：已核对长度的两字节 BGR555、三字节 BGR 或四字节 BGRA。
// 返回：非预乘颜色，五位通道布局的最高属性位不参与透明度计算。
func tgaColor(sample []byte) color.NRGBA {
	if len(sample) == 2 {
		value := binary.LittleEndian.Uint16(sample)
		return color.NRGBA{
			R: uint8(((value>>10&31)*255 + 15) / 31),
			G: uint8(((value>>5&31)*255 + 15) / 31),
			B: uint8(((value&31)*255 + 15) / 31),
			A: 255,
		}
	}
	alpha := uint8(255)
	if len(sample) == 4 {
		alpha = sample[3]
	}
	return color.NRGBA{
		R: sample[2],
		G: sample[1],
		B: sample[0],
		A: alpha,
	}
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
	size := (int(data[16]) + 7) / 8
	offset := 18 + int(data[0])
	indexed := data[2] == 1 || data[2] == 9
	gray := data[2] == 3 || data[2] == 11
	first := int(binary.LittleEndian.Uint16(data[3:]))
	var colors []color.NRGBA
	if data[1] == 1 {
		count := int(binary.LittleEndian.Uint16(data[5:]))
		stride := (int(data[7]) + 7) / 8
		// 色表紧跟图像 ID。即使真彩或灰度不引用它，也要越过完整色表才能读取像素。
		end := offset + count*stride
		if end > len(data) {
			return nil, decodeErr("truncated TGA color map")
		}
		if indexed {
			if count == 0 {
				return nil, decodeErr("empty TGA color map")
			}
			colors = make([]color.NRGBA, count)
			for i := range colors {
				start := offset + i*stride
				colors[i] = tgaColor(data[start : start+stride])
			}
		}
		offset = end
	}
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
				switch {
				case indexed:
					index := int(sample[0])
					if size == 2 {
						index = int(binary.LittleEndian.Uint16(sample))
					}
					// 起始索引可以非零，未声明的索引不能映射到默认颜色。
					if index < first || index-first >= len(colors) {
						return nil, decodeErr("TGA index outside color map")
					}
					pixel = colors[index-first]
				case gray:
					pixel = color.NRGBA{
						R: sample[0],
						G: sample[0],
						B: sample[0],
						A: 255,
					}
					if size == 2 {
						pixel.A = sample[1]
					}
				default:
					pixel = tgaColor(sample)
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
