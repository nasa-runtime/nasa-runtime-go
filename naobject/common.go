// common.go —— 跨后端共享的纯函数（对照 Rust oss/common.rs）。
// key/路径构造、ext 提取、kbToMb、threshold 选择 —— 都是保真核心，单测覆盖。
package naobject

import (
	"fmt"
	"math/rand"
	"strings"
)

const (
	kb int64 = 1024
	mb int64 = kb * kb
)

// random16 生成 16 位随机字母数字（对照 Rust random16 / Java StringUtils.random(16)，用于合并文件名）。
func random16() string {
	const cs = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, 16)
	for i := range b {
		b[i] = cs[rand.Intn(len(cs))]
	}
	return string(b)
}

// kbToMb 文件大小 → b/kb/M 字符串（整数除，对照 Rust kb_to_mb / Java AUpload.kbToMb）。
// <1KB→"{n}b"、<1MB→"{n}kb"、否则 "{n}M"。
func kbToMb(size int64) string {
	switch {
	case size < kb:
		return fmt.Sprintf("%db", size)
	case size < mb:
		return fmt.Sprintf("%dkb", size/kb) // 整数除
	default:
		return fmt.Sprintf("%dM", size/mb) // 整数除
	}
}

// s3Ext 云端（S3）扩展名：filename[lastIndexOf('.')..]（**含点**），小写。无点 → ""。
// 对照 Rust s3_ext / Java S3 filename.substring(filename.lastIndexOf("."))。
func s3Ext(filename string) string {
	if i := strings.LastIndexByte(filename, '.'); i >= 0 {
		return strings.ToLower(filename[i:])
	}
	return ""
}

// nfsExt NFS 扩展名：filename[lastIndexOf('.')+1..]（**不含点**），小写。
// 无点 → 整个文件名小写（对照 Java substring(lastIndexOf+1)，-1+1=0，即整名）。
// 对照 Rust nfs_ext。
func nfsExt(filename string) string {
	if i := strings.LastIndexByte(filename, '.'); i >= 0 {
		return strings.ToLower(filename[i+1:])
	}
	return strings.ToLower(filename)
}

// stripLeadingSlash 去开头 '/'（oss key 不能以 / 开头）。对照 Rust strip_leading_slash。
func stripLeadingSlash(s string) string {
	return strings.TrimPrefix(s, "/")
}

// s3Key 云端 key：strip(postfixPath) + "/" + prefixName + extWithDot（ext 含点）。对照 Rust s3_key。
func s3Key(postfixPath, prefixName, extWithDot string) string {
	return fmt.Sprintf("%s/%s%s", stripLeadingSlash(postfixPath), prefixName, extWithDot)
}

// s3RelativePath 云端相对路径："/" + key。对照 Rust s3_relative_path。
func s3RelativePath(key string) string {
	return "/" + key
}

// selectThreshold 选 threshold：在 threshold <= fileSizeBytes/1024（即 KB）的项里取 **threshold 最大者**
// （= Java「降序后取首个满足」）。无满足项 → nil。对照 Rust select_threshold。
func selectThreshold(thresholds []ImageThreshold, fileSizeBytes int64) *ImageThreshold {
	sizeKb := fileSizeBytes / 1024 // 整数除，对齐 Java
	var best *ImageThreshold
	for i := range thresholds {
		t := &thresholds[i]
		if t.Threshold <= sizeKb {
			if best == nil || t.Threshold > best.Threshold {
				best = t
			}
		}
	}
	return best
}

// shouldCompress 选中的 threshold 是否真要压缩：
// CompSize!=1 || (Scale 有且!=1) || (Width&&Height 都有)。对照 Rust should_compress。
func shouldCompress(t *ImageThreshold) bool {
	if t.CompSize != 1.0 {
		return true
	}
	if t.Scale != nil && *t.Scale != 1.0 {
		return true
	}
	if t.Width != nil && t.Height != nil {
		return true
	}
	return false
}

// imageCompressApplies 外层图片压缩开关：
// Enable && len(Thresholds)>0 && Postfixes(小写)包含 extNoDot。对照 Rust image_compress_applies。
func imageCompressApplies(compress *ImageCompress, extNoDot string) bool {
	if !compress.Enable || len(compress.Thresholds) == 0 {
		return false
	}
	for _, p := range compress.Postfixes {
		if strings.ToLower(p) == extNoDot { // postfix 大小写不敏感匹配
			return true
		}
	}
	return false
}
