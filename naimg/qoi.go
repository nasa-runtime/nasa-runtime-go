package naimg

import (
	"bytes"
	"encoding/binary"
	"image"
)

const qoiEnd = "\x00\x00\x00\x00\x00\x00\x00\x01"

// decodeQOI 业务作用：按 QOI 指令恢复非预乘颜色，要求像素数与结束标记同时吻合。
// 参数说明：
// - data：具有 qoif 签名的完整文件。
// 返回：完整单帧，头部、像素预算或指令长度不合法时拒绝部分解码。
func decodeQOI(data []byte) (image.Image, error) {
	if len(data) < 22 || (data[12] != 3 && data[12] != 4) || data[13] > 1 || !bytes.HasSuffix(data, []byte(qoiEnd)) {
		return nil, decodeErr("invalid QOI header or end marker")
	}
	width := int(binary.BigEndian.Uint32(data[4:]))
	height := int(binary.BigEndian.Uint32(data[8:]))
	if !fitsImagePixels(width, height, maxInputPixels) {
		return nil, decodeErr("input pixel budget exceeded")
	}
	stream := data[14 : len(data)-len(qoiEnd)]
	// 单个游程最多覆盖 62 个像素，过短的输入不能申请整个声明帧。
	if len(stream) < (width*height+61)/62 {
		return nil, decodeErr("truncated QOI frame")
	}
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	var index [64][4]byte
	px := [4]byte{0, 0, 0, 255}
	out := img.Pix
	for len(stream) > 0 {
		op := stream[0]
		stream = stream[1:]
		count := 1
		switch {
		case op >= 0xfe:
			n := 3 + int(op&1)
			if len(stream) < n {
				return nil, decodeErr("truncated QOI color")
			}
			copy(px[:n], stream[:n])
			stream = stream[n:]
		case op < 0x40:
			px = index[op]
		case op < 0x80:
			// QOI 的差值按字节回绕，不能饱和截断到通道边界。
			px[0] += (op >> 4 & 3) - 2
			px[1] += (op >> 2 & 3) - 2
			px[2] += (op & 3) - 2
		case op < 0xc0:
			if len(stream) == 0 {
				return nil, decodeErr("truncated QOI luma")
			}
			dg := (op & 63) - 32
			px[0] += dg + (stream[0] >> 4) - 8
			px[1] += dg
			px[2] += dg + (stream[0] & 15) - 8
			stream = stream[1:]
		default:
			count = 1 + int(op&63)
		}
		if count > len(out)/4 {
			return nil, decodeErr("QOI packet exceeds frame")
		}
		index[(px[0]*3+px[1]*5+px[2]*7+px[3]*11)&63] = px
		for range count {
			copy(out[:4], px[:])
			out = out[4:]
		}
	}
	if len(out) != 0 {
		return nil, decodeErr("incomplete QOI frame")
	}
	return img, nil
}

// encodeQOI 业务作用：以 QOI 的原色与游程指令保存直通 RGBA，透明像素不合成到背景色。
// 参数说明：
// - img：按行紧密排列的非预乘像素。
// 返回：含四通道声明和完整结束标记的 QOI 文件。
func encodeQOI(img *image.NRGBA) []byte {
	data := make([]byte, 14)
	copy(data, "qoif")
	binary.BigEndian.PutUint32(data[4:], uint32(img.Rect.Dx()))
	binary.BigEndian.PutUint32(data[8:], uint32(img.Rect.Dy()))
	data[12] = 4
	last := [4]byte{0, 0, 0, 255}
	pixels := img.Pix
	for len(pixels) > 0 {
		px := [4]byte(pixels[:4])
		pixels = pixels[4:]
		if px == last {
			count := 1
			for count < 62 && len(pixels) > 0 && [4]byte(pixels[:4]) == px {
				pixels = pixels[4:]
				count++
			}
			data = append(data, 0xc0|byte(count-1))
		} else if px[3] == last[3] {
			data = append(data, 0xfe, px[0], px[1], px[2])
		} else {
			data = append(data, 0xff, px[0], px[1], px[2], px[3])
		}
		last = px
	}
	return append(data, qoiEnd...)
}
