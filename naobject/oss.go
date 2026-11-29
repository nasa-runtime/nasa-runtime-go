// Package naobject 提供文件上传与存储接口，支持本地文件、S3、切片和视频处理。
// 路径、凭据与资源生命周期由使用方配置；不同后端的覆盖、分片和失败语义由具体 API 决定。
package naobject

import (
	"context"
	"encoding/json"
	"fmt"
)

// ==================== 错误（对照 Rust OssError 枚举）====================

// ErrorKind 错误分类，对齐 Rust OssError 的六个变体。
type ErrorKind int

const (
	// KindIo IO / 落盘错误。
	KindIo ErrorKind = iota
	// KindBackend 上传后端错误（S3 等）。
	KindBackend
	// KindChunk 分片状态错误（缺切片 / 元数据缺失 / 首块过小等）。
	KindChunk
	// KindImage 图片压缩错误。
	KindImage
	// KindCache 缓存（ChunkStore）错误。
	KindCache
	// KindConfig 配置 / 参数错误。
	KindConfig
)

// OssError oss 错误，携带分类 Kind 与详细信息 Msg（对照 Rust OssError）。
type OssError struct {
	Kind ErrorKind
	Msg  string
}

// Error 实现 error 接口；前缀对齐 Rust OssError 的 Display 文案。
func (e *OssError) Error() string {
	switch e.Kind {
	case KindIo:
		return "oss io error: " + e.Msg
	case KindBackend:
		return "oss backend error: " + e.Msg
	case KindChunk:
		return "oss chunk error: " + e.Msg
	case KindImage:
		return "oss image error: " + e.Msg
	case KindCache:
		return "oss cache error: " + e.Msg
	case KindConfig:
		return "oss config error: " + e.Msg
	default:
		return "oss error: " + e.Msg
	}
}

// 内部构造各类错误的小工具，保持调用点简洁。返回标准 error 接口，规避 typed nil interface 隐患。
func ioErr(format string, a ...any) error {
	return &OssError{Kind: KindIo, Msg: fmt.Sprintf(format, a...)}
}
func backendErr(format string, a ...any) error {
	return &OssError{Kind: KindBackend, Msg: fmt.Sprintf(format, a...)}
}
func chunkErr(format string, a ...any) error {
	return &OssError{Kind: KindChunk, Msg: fmt.Sprintf(format, a...)}
}
func cacheErr(format string, a ...any) error {
	return &OssError{Kind: KindCache, Msg: fmt.Sprintf(format, a...)}
}

// ==================== 载体类型 ====================

// UploadParam 上传参数（对照 Rust UploadParam，MultipartFile → []byte）。
type UploadParam struct {
	// Filename 文件全名（含后缀）。
	Filename string
	// Data 文件数据。
	Data []byte
	// VideoFrames 视频取帧配置（空=不取帧）。
	VideoFrames []VideoFrame
	// PrefixPath 由宿主指定的 NFS 落盘根或 S3 视频拼装与派生暂存根。
	PrefixPath string
	// PostfixPath 路径后缀（对象 key 的目录部分）。
	PostfixPath string
	// PrefixName 文件名（不含后缀）。
	PrefixName string
}

// Chunk 分片（对照 Rust Chunk，Java 的 Chunk extends UploadParam → Go 用组合）。
type Chunk struct {
	// Param 上传参数（Data = 本分片字节）。
	Param UploadParam
	// Chunks 分片总数。
	Chunks int32
	// Number 当前分片序号（1-based）。
	Number int32
}

// VideoFrame 视频取帧配置（对照 Rust VideoFrame）。
//
// 保真点：对齐 Java 字段初值（Format="png"、CompSize=0.5）。Rust 用 #[serde(default)]
// 让缺字段反序列化取默认值，Go 侧用自定义 UnmarshalJSON：先把整个结构填上默认值，再
// 把 JSON 覆盖到其上 —— 这样缺失字段保留默认（等价 Jackson / serde default）。
//
// 字段名兼容：调用方沿用 Java OSS 的 camelCase JSON（compSize/keepAspectRatio），同时
// 兼容旧 snake_case 输入（comp_size/keep_aspect_ratio），对应 Rust 的 rename + alias。
type VideoFrame struct {
	// Time 取帧时间点（ms）；<=0 取首个有效帧。
	Time int64
	// Width 输出宽（0=原宽）。
	Width int32
	// Height 输出高（0=原高）。
	Height int32
	// CompSize 压缩质量（0.0–1.0）。默认 0.5（对照 Java compSize=0.5f）。
	CompSize float32
	// Format 输出图片格式（如 jpg/png）。默认 "png"（对照 Java format="png"）。
	Format string
	// Extension 文件名附加后缀（可空）。
	Extension string
	// KeepAspectRatio 保持纵横比（nil = 未指定，按保持比例处理）。
	KeepAspectRatio *bool
}

// defaultVideoFrame 返回 VideoFrame 的非零默认值（对照 Rust impl Default for VideoFrame）。
func defaultVideoFrame() VideoFrame {
	return VideoFrame{
		Time:            0,
		Width:           0,
		Height:          0,
		CompSize:        0.5,
		Format:          "png",
		Extension:       "",
		KeepAspectRatio: nil,
	}
}

// UnmarshalJSON 自定义反序列化：先填默认值再覆盖 JSON 字段，且兼容 camelCase/snake_case 双别名。
// 这是把 Rust 的 #[serde(default)] + rename/alias 在 Go 侧落地的关键步骤。
func (v *VideoFrame) UnmarshalJSON(data []byte) error {
	// 第一步：以非零默认值打底（缺字段即取默认，等价 serde default）。
	*v = defaultVideoFrame()

	// 第二步：解码到一个所有字段都用指针的影子结构，从而区分「字段缺失（nil）」与「显式给值」。
	// 同时为两套字段名各列一个别名键（camelCase 主名 + snake_case alias）。
	type shadow struct {
		Time            *int64   `json:"time"`
		Width           *int32   `json:"width"`
		Height          *int32   `json:"height"`
		CompSizeCamel   *float32 `json:"compSize"`
		CompSizeSnake   *float32 `json:"comp_size"`
		Format          *string  `json:"format"`
		Extension       *string  `json:"extension"`
		KeepAspectCamel *bool    `json:"keepAspectRatio"`
		KeepAspectSnake *bool    `json:"keep_aspect_ratio"`
	}
	var s shadow
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}

	// 第三步：仅当字段在 JSON 中出现（非 nil）才覆盖默认值。
	if s.Time != nil {
		v.Time = *s.Time
	}
	if s.Width != nil {
		v.Width = *s.Width
	}
	if s.Height != nil {
		v.Height = *s.Height
	}
	// camelCase 优先；缺则用 snake_case（与 Rust alias 等价）。
	if s.CompSizeCamel != nil {
		v.CompSize = *s.CompSizeCamel
	} else if s.CompSizeSnake != nil {
		v.CompSize = *s.CompSizeSnake
	}
	if s.Format != nil {
		v.Format = *s.Format
	}
	if s.Extension != nil {
		v.Extension = *s.Extension
	}
	if s.KeepAspectCamel != nil {
		v.KeepAspectRatio = s.KeepAspectCamel
	} else if s.KeepAspectSnake != nil {
		v.KeepAspectRatio = s.KeepAspectSnake
	}
	return nil
}

// ==================== 配置 ====================

// OssConfig oss 配置（对照 Rust OssConfig / Java NasaOssConfig，nasa.oss）。
type OssConfig struct {
	// ChunkDataCache 分片暂存：false=盘（默认）、true=redis。
	ChunkDataCache bool
	// ChunkCacheTimeoutMs 分片数据缓存过期（ms），默认 3_600_000（1h）。
	ChunkCacheTimeoutMs int64
	// ImageCompress 图片压缩配置。
	ImageCompress ImageCompress
	// VideoFrameTypes 视频取帧类型（mp4/mov…）。
	VideoFrameTypes []string
}

// defaultOssConfig 返回 OssConfig 的非零默认值（对照 Rust impl Default for OssConfig）。
func defaultOssConfig() OssConfig {
	return OssConfig{
		ChunkDataCache:      false,
		ChunkCacheTimeoutMs: 1000 * 60 * 60, // 1h
		ImageCompress:       ImageCompress{},
		VideoFrameTypes:     nil,
	}
}

// UnmarshalJSON 自定义反序列化：先填默认值（ChunkCacheTimeoutMs=1h）再覆盖（对照 Rust #[serde(default)]）。
func (c *OssConfig) UnmarshalJSON(data []byte) error {
	*c = defaultOssConfig()
	type shadow struct {
		ChunkDataCache      *bool          `json:"chunkDataCache"`
		ChunkDataCacheSnake *bool          `json:"chunk_data_cache"`
		ChunkCacheTimeoutMs *int64         `json:"chunkCacheTimeoutMs"`
		ChunkCacheTimeoutSn *int64         `json:"chunk_cache_timeout_ms"`
		ImageCompress       *ImageCompress `json:"imageCompress"`
		ImageCompressSnake  *ImageCompress `json:"image_compress"`
		VideoFrameTypes     *[]string      `json:"videoFrameTypes"`
		VideoFrameTypesSn   *[]string      `json:"video_frame_types"`
	}
	var s shadow
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	if s.ChunkDataCache != nil {
		c.ChunkDataCache = *s.ChunkDataCache
	} else if s.ChunkDataCacheSnake != nil {
		c.ChunkDataCache = *s.ChunkDataCacheSnake
	}
	if s.ChunkCacheTimeoutMs != nil {
		c.ChunkCacheTimeoutMs = *s.ChunkCacheTimeoutMs
	} else if s.ChunkCacheTimeoutSn != nil {
		c.ChunkCacheTimeoutMs = *s.ChunkCacheTimeoutSn
	}
	if s.ImageCompress != nil {
		c.ImageCompress = *s.ImageCompress
	} else if s.ImageCompressSnake != nil {
		c.ImageCompress = *s.ImageCompressSnake
	}
	if s.VideoFrameTypes != nil {
		c.VideoFrameTypes = *s.VideoFrameTypes
	} else if s.VideoFrameTypesSn != nil {
		c.VideoFrameTypes = *s.VideoFrameTypesSn
	}
	return nil
}

// ImageCompress 图片压缩配置（对照 Rust ImageCompress / Java NasaOssConfig.ImageCompress）。
// 默认全零值即可（enable=false / 空表），故无需自定义 UnmarshalJSON。
type ImageCompress struct {
	// Enable 是否启用。
	Enable bool `json:"enable"`
	// Postfixes 触发压缩的图片后缀（不含点，如 png/jpg）。
	Postfixes []string `json:"postfixes"`
	// Thresholds 阈值表。
	Thresholds []ImageThreshold `json:"thresholds"`
}

// ImageThreshold 压缩阈值（对照 Rust ImageThreshold / Java NasaOssConfig.ImageThreshold）。
type ImageThreshold struct {
	// Threshold 压缩阈值（KB）：当 Threshold <= fileSizeBytes/1024 时命中，多条命中取 Threshold 最大者。
	// Threshold=0 是有效值 —— 任意非负大小文件都可命中。
	Threshold int64
	// CompSize 大小压缩比 0.0–1.0（quality）。默认 1.0（对照 Rust comp_size=1.0）。
	CompSize float32
	// Scale 尺寸缩放比（>0）。nil = 未指定。
	Scale *float64
	// Width 目标宽（与高等比）。nil = 未指定。
	Width *int32
	// Height 目标高（与宽等比）。nil = 未指定。
	Height *int32
}

// defaultImageThreshold 返回 ImageThreshold 的非零默认值（对照 Rust impl Default：comp_size=1.0）。
func defaultImageThreshold() ImageThreshold {
	return ImageThreshold{
		Threshold: 0,
		CompSize:  1.0,
		Scale:     nil,
		Width:     nil,
		Height:    nil,
	}
}

// UnmarshalJSON 自定义反序列化：先填默认值（CompSize=1.0）再覆盖（对照 Rust #[serde(default)]）。
func (t *ImageThreshold) UnmarshalJSON(data []byte) error {
	*t = defaultImageThreshold()
	type shadow struct {
		Threshold     *int64   `json:"threshold"`
		CompSizeCamel *float32 `json:"compSize"`
		CompSizeSnake *float32 `json:"comp_size"`
		Scale         *float64 `json:"scale"`
		Width         *int32   `json:"width"`
		Height        *int32   `json:"height"`
	}
	var s shadow
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	if s.Threshold != nil {
		t.Threshold = *s.Threshold
	}
	if s.CompSizeCamel != nil {
		t.CompSize = *s.CompSizeCamel
	} else if s.CompSizeSnake != nil {
		t.CompSize = *s.CompSizeSnake
	}
	if s.Scale != nil {
		t.Scale = s.Scale
	}
	if s.Width != nil {
		t.Width = s.Width
	}
	if s.Height != nil {
		t.Height = s.Height
	}
	return nil
}

// ==================== UploadFile 接口 ====================

// UploadFile 对象上传抽象（对照 Rust trait UploadFile / Java UploadFile）。各后端实现之。
//
// Rust 全 async → Go 同步方法。每个方法带 context.Context 透传取消/超时（地道 Go）。
type UploadFile interface {
	// Upload 上传单文件，返回相对路径（对照 Rust upload）。
	Upload(ctx context.Context, data []byte, filename, prefixPath, postfixPath, prefixName string) (string, error)
	// UploadParam 上传（含视频取帧）（对照 Rust upload_param）。
	UploadParam(ctx context.Context, p UploadParam) (string, error)
	// ChunkUpload 上传一个分片（对照 Rust chunk_upload）。
	ChunkUpload(ctx context.Context, chunk Chunk) error
	// ChunkMerge 合并分片，返回相对路径（对照 Rust chunk_merge）。
	ChunkMerge(ctx context.Context, p UploadParam) (string, error)
	// ChunkUploadedNumbers 已上传的分片号（对照 Rust chunk_uploaded_numbers：去元数据键 → int32 →
	// size==1 不排序、否则升序）。
	ChunkUploadedNumbers(ctx context.Context, filename string) ([]int32, error)
}
