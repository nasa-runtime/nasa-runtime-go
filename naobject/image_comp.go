// image_comp.go —— 图片压缩适配（调 nasa/naimg）。对照 Rust oss/image_comp.rs。
package naobject

import (
	"fmt"

	nimage "nasa/naimg"
)

// compressWithThreshold 按选中的 threshold 压缩图片字节。**保留输入格式**（format=""，对照 thumbnailator 沿用源格式）。
//
// 对照 Java：Width||Height 缺 → 走 scale 分支（compress(in, compSize, scale, fos)）；
// 否则走 size 分支（compress(in, compSize, width, height, null, fos)）。
func compressWithThreshold(data []byte, t *ImageThreshold) ([]byte, error) {
	quality := float64(t.CompSize)
	if t.Width != nil && t.Height != nil {
		w, h := *t.Width, *t.Height
		// 非法配置 fail-fast，不静默 max(1) 修正（绕过 image 包的 width/height>0 校验）。
		// yml/threshold 配错属配置错误 → KindConfig。
		if w <= 0 || h <= 0 {
			return nil, &OssError{
				Kind: KindConfig,
				Msg:  fmt.Sprintf("image_compress width/height must be > 0, got width=%d, height=%d", w, h),
			}
		}
		// size 分支：质量 + 定宽高（keepAspect=nil → 保持比例贴框）。
		q := quality
		out, err := nimage.CompressSize(data, &q, int(w), int(h), nil, "")
		if err != nil {
			return nil, &OssError{Kind: KindImage, Msg: err.Error()}
		}
		return out, nil
	}
	// scale 分支：scale<=0 由 image 包校验报错，oss 不再静默。
	scale := 1.0
	if t.Scale != nil {
		scale = *t.Scale
	}
	out, err := nimage.CompressScale(data, quality, scale, "")
	if err != nil {
		return nil, &OssError{Kind: KindImage, Msg: err.Error()}
	}
	return out, nil
}
