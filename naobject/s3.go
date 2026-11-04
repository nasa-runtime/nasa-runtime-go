// s3.go —— AWS S3 后端 NasaAwsS3（对照 Rust oss/s3.rs / Java NasaAwsS3）。
//
// S3 Client 由调用方注入（替 Java @Bean）。分片磁盘暂存的过期清理用 time.AfterFunc（替 Java TimingWheel /
// Rust tokio::time），重启重建走 Init（替 Java Initialization.before()）。
package naobject

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	nasadate "nasa/nabase/date"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// minimum S3 首块最小 5MB（对照 Rust MINIMUM / Java MINIMUM）。
const minimum int64 = 1024 * 1024 * 5

// S3Config AWS S3 配置（对照 Rust S3Config / Java NasaAwsS3Config；凭证在注入的 client 里）。
type S3Config struct {
	// Schema 协议（默认 https）。
	Schema string
	// Endpoint endpoint（如 s3.ap-east-1.amazonaws.com）。
	Endpoint string
	// BucketName bucket 名。
	BucketName string
	// Domain 场景→域名映射；空则用 {default: schema://bucket.endpoint}。
	Domain map[string]string
	// ChunkPath 分片磁盘暂存 + chunk_conf 目录（对照 Java getChunkPath）。
	ChunkPath string
}

// DefaultS3Config 返回 S3Config 的非零默认值（对照 Rust impl Default for S3Config）。
func DefaultS3Config() S3Config {
	return S3Config{
		Schema:    "https",
		ChunkPath: filepath.Join(os.TempDir(), "oss_chunks"),
	}
}

// partETag 分片号→etag 对（合并 multipart 用）。对照 Rust (i32, String)。
type partETag struct {
	number int32
	etag   string
}

// NasaAwsS3 AWS S3 上传后端。对照 Rust NasaAwsS3。
type NasaAwsS3 struct {
	config OssConfig
	s3     S3Config
	client *s3.Client
	store  ChunkStore
	nfs    *NasaNfs // 仅视频取帧兜底用到
	domain map[string]string
}

// 编译期断言：NasaAwsS3 实现 UploadFile。
var _ UploadFile = (*NasaAwsS3)(nil)

// NewNasaAwsS3 构造（对照 Rust NasaAwsS3::new；chunk_store/nfs 显式注入替基类默认）。
func NewNasaAwsS3(config OssConfig, s3cfg S3Config, client *s3.Client, store ChunkStore, nfs *NasaNfs) *NasaAwsS3 {
	domain := s3cfg.Domain
	if len(domain) == 0 {
		domain = map[string]string{
			"default": fmt.Sprintf("%s://%s.%s", s3cfg.Schema, s3cfg.BucketName, s3cfg.Endpoint),
		}
	}
	return &NasaAwsS3{
		config: config,
		s3:     s3cfg,
		client: client,
		store:  store,
		nfs:    nfs,
		domain: domain,
	}
}

// GetDomain 取域名（对照 Rust get_domain / Java getDomain：get(scenes).orElse(default)）。
func (a *NasaAwsS3) GetDomain(scenes string) string {
	if d, ok := a.domain[scenes]; ok {
		return d
	}
	return a.domain["default"]
}

// Init 启动重载：从 chunk_conf 重建过期清理任务（对照 Rust init / Java Initialization.before()）。
func (a *NasaAwsS3) Init() error {
	m := chunkConfRead(a.s3.ChunkPath)
	now := nasadate.NowMs()
	for pfnu, expireAt := range m {
		delay := expireAt - now
		if delay < 0 {
			delay = 0
		}
		a.spawnCleanup(pfnu, delay)
	}
	return nil
}

func s3MetaKey(filename string) string      { return filename + "-key" }
func s3MetaUploadID(filename string) string { return filename + "-uploadId" }

// putObject PutObject（ACL=public-read）。
func (a *NasaAwsS3) putObject(ctx context.Context, key string, body []byte) error {
	_, err := a.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(a.s3.BucketName),
		Key:    aws.String(key),
		ACL:    s3types.ObjectCannedACLPublicRead,
		Body:   bytes.NewReader(body),
	})
	if err != nil {
		return backendErr("put_object: %v", err)
	}
	return nil
}

// spawnCleanup 挂一个延时清理任务（替 Java TimingWheel.exec / Rust tokio::spawn+sleep）：
// 用 time.AfterFunc，到期后删盘 + 去 chunk_conf。
func (a *NasaAwsS3) spawnCleanup(pfnu string, delayMs int64) {
	chunkPath := a.s3.ChunkPath
	time.AfterFunc(time.Duration(delayMs)*time.Millisecond, func() {
		_ = os.Remove(pfnu)
		_ = chunkConfRemove(chunkPath, pfnu)
	})
}

// removeChunkNow 立即清理（对照 Java removeChunkConsumer.accept(pfnu, true)）：删盘 + 去 chunk_conf。
func (a *NasaAwsS3) removeChunkNow(pfnu string) {
	_ = os.Remove(pfnu)
	_ = chunkConfRemove(a.s3.ChunkPath, pfnu)
}

// cleanupOnChunkError 分片上传异常时的清理（对照 Java catch 块：del(filename) + 按 cache 清数据）。
func (a *NasaAwsS3) cleanupOnChunkError(ctx context.Context, filename, pfnu string) {
	_ = a.store.Del(ctx, filename)
	if a.config.ChunkDataCache {
		_ = a.store.Del(ctx, filename+"_data")
	} else {
		a.removeChunkNow(pfnu)
	}
}

// Upload 上传单文件，返回相对路径。对照 Rust NasaAwsS3::upload。
func (a *NasaAwsS3) Upload(ctx context.Context, data []byte, filename, _prefixPath, postfixPath, prefixName string) (string, error) {
	// S3 丢弃 prefixPath（对照 Java 参数名 discard）。
	ext := s3Ext(filename) // 含点：用于对象 key（路径必须带点，如 abc.jpg）
	key := s3Key(postfixPath, prefixName, ext)
	relativePath := s3RelativePath(key)

	// 图片压缩的 postfixes 匹配：**逐字保真 Java —— 用含点 ext（s3Ext）**。
	// Java S3 用 filename.substring(lastIndexOf(".")) = 含点（.jpg），而 postfixes 配置不含点（png/jpg）
	// → **永不匹配 = 死分支，S3 从不压缩、存原图**（这是 Java 的 bug，但保真照搬，不修）。
	// 仅当 postfixes 配成含点（.jpg）才命中，与 Java 一致。NFS 用不含点 ext（正常压缩），两后端不对称是 Java 原样。
	compress := &a.config.ImageCompress
	if imageCompressApplies(compress, ext) {
		if t := selectThreshold(compress.Thresholds, int64(len(data))); t != nil {
			if shouldCompress(t) {
				out, err := compressWithThreshold(data, t)
				if err != nil {
					return "", err
				}
				if err := a.putObject(ctx, key, out); err != nil {
					return "", err
				}
				return relativePath, nil
			}
		}
	}

	if err := a.putObject(ctx, key, data); err != nil {
		return "", err
	}
	return relativePath, nil
}

// UploadParam 上传（含视频取帧）。对照 Rust NasaAwsS3::upload_param。
func (a *NasaAwsS3) UploadParam(ctx context.Context, p UploadParam) (string, error) {
	// 视频取帧路径较复杂（NFS 中转 + 取帧回传），单独走 s3UploadWithFrames。
	ext := nfsExt(p.Filename)
	isVideo := len(p.VideoFrames) > 0 && containsFold(a.config.VideoFrameTypes, ext)
	if isVideo {
		return s3UploadWithFrames(ctx, a, p)
	}
	return a.Upload(ctx, p.Data, p.Filename, p.PrefixPath, p.PostfixPath, p.PrefixName)
}

// ChunkUpload 上传一个分片。对照 Rust NasaAwsS3::chunk_upload。
func (a *NasaAwsS3) ChunkUpload(ctx context.Context, chunk Chunk) error {
	filename := chunk.Param.Filename
	number := chunk.Number
	numberS := strconv.Itoa(int(number))
	fnk := s3MetaKey(filename)
	fnu := s3MetaUploadID(filename)

	data := chunk.Param.Data
	size := int64(len(data))

	// 首块校验：chunks>1 && number==1 && size<5MB → 错误（AWS 硬限制）。
	// **提前到 create_multipart_upload 之前** —— 否则首块过小直接 return 会把已写入的 -key/-uploadId
	// 缓存残留下来，下次同名分片复用旧 key/uploadId、状态不可预期。data 已在内存，先算 size 再决定是否创建
	// multipart，从根上避免残留（无需事后 cleanup，也不产生悬挂的 remote multipart）。
	if chunk.Chunks > 1 && number == 1 && size < minimum {
		return chunkErr("The first block of an Amazon S3 upload chunk must be at least 5MB.")
	}

	// key：用缓存的 -key，否则按 random16 + 含点 ext 构造。
	var key string
	if b, err := a.store.HGet(ctx, filename, fnk); err != nil {
		return err
	} else if len(b) > 0 {
		key = string(b)
	} else {
		ext := s3Ext(filename)
		pp := fmt.Sprintf("%s/%s%s", chunk.Param.PostfixPath, random16(), ext)
		key = stripLeadingSlash(pp)
	}

	// uploadId：computeIfAbsent（缺则 create_multipart_upload + 存 -key/-uploadId）。
	var uploadID string
	if b, err := a.store.HGet(ctx, filename, fnu); err != nil {
		return err
	} else if len(b) > 0 {
		uploadID = string(b)
	} else {
		if err := a.store.HSet(ctx, filename, fnk, []byte(key)); err != nil {
			return err
		}
		resp, err := a.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(a.s3.BucketName),
			Key:    aws.String(key),
			ACL:    s3types.ObjectCannedACLPublicRead,
		})
		if err != nil {
			return backendErr("create_multipart_upload: %v", err)
		}
		if resp.UploadId != nil {
			uploadID = *resp.UploadId
		}
		if err := a.store.HSet(ctx, filename, fnu, []byte(uploadID)); err != nil {
			return err
		}
	}

	fnuFile := fmt.Sprintf("%s%d", filename, number)
	pfnu := filepath.Join(a.s3.ChunkPath, fnuFile)

	// upload_part；失败走异常清理（对照 Java catch）。
	resp, err := a.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:     aws.String(a.s3.BucketName),
		Key:        aws.String(key),
		UploadId:   aws.String(uploadID),
		PartNumber: aws.Int32(number),
		Body:       bytes.NewReader(data),
	})
	if err != nil {
		a.cleanupOnChunkError(ctx, filename, pfnu)
		return backendErr("upload_part: %v", err)
	}
	etag := ""
	if resp.ETag != nil {
		etag = *resp.ETag
	}

	if err := a.store.HSet(ctx, filename, numberS, []byte(etag)); err != nil {
		return err
	}
	if err := a.store.Expire(ctx, filename, a.config.ChunkCacheTimeoutMs); err != nil {
		return err
	}

	// 分片数据双存储（redis _data hash 或 磁盘 chunk_path）。
	if a.config.ChunkDataCache {
		fnd := filename + "_data"
		if err := a.store.HSet(ctx, fnd, numberS, data); err != nil {
			return err
		}
		if err := a.store.Expire(ctx, fnd, a.config.ChunkCacheTimeoutMs); err != nil {
			return err
		}
	} else {
		if err := os.MkdirAll(a.s3.ChunkPath, 0o755); err != nil {
			return ioErr("mkdir chunk_path: %v", err)
		}
		if err := os.WriteFile(pfnu, data, 0o644); err != nil {
			return ioErr("write chunk: %v", err)
		}
		expireAt := nasadate.NowMs() + a.config.ChunkCacheTimeoutMs
		if err := chunkConfAdd(a.s3.ChunkPath, pfnu, expireAt); err != nil {
			return err
		}
		a.spawnCleanup(pfnu, a.config.ChunkCacheTimeoutMs)
	}
	return nil
}

// ChunkMerge 合并分片，返回相对路径。对照 Rust NasaAwsS3::chunk_merge。
func (a *NasaAwsS3) ChunkMerge(ctx context.Context, p UploadParam) (string, error) {
	filename := p.Filename
	fnk := s3MetaKey(filename)
	fnu := s3MetaUploadID(filename)

	all, err := a.store.HGetAll(ctx, filename)
	if err != nil {
		return "", err
	}
	uidB, ok := all[fnu]
	if !ok {
		return "", chunkErr("%s 缺 uploadId", filename)
	}
	uploadID := string(uidB)
	keyB, ok := all[fnk]
	if !ok {
		return "", chunkErr("%s 缺 key", filename)
	}
	key := string(keyB)

	// 收集 number→etag（排除元数据键），按 part number 升序。
	var parts []partETag
	for k, v := range all {
		if k == fnk || k == fnu {
			continue
		}
		if n, err := strconv.Atoi(k); err == nil {
			parts = append(parts, partETag{number: int32(n), etag: string(v)})
		}
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].number < parts[j].number })

	completed := make([]s3types.CompletedPart, 0, len(parts))
	for i := range parts {
		completed = append(completed, s3types.CompletedPart{
			PartNumber: aws.Int32(parts[i].number),
			ETag:       aws.String(parts[i].etag),
		})
	}

	_, err = a.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(a.s3.BucketName),
		Key:             aws.String(key),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &s3types.CompletedMultipartUpload{Parts: completed},
	})
	if err != nil {
		return "", backendErr("complete_multipart_upload: %v", err)
	}

	relative := s3RelativePath(key)
	// 删 -uploadId/-key 两个 field（对照 Java del(filename, fnu, fnk)）。
	if err := a.store.DelFields(ctx, filename, fnu, fnk); err != nil {
		return "", err
	}

	// 视频取帧分支；非视频 → 清临时分片数据后返回。
	ext := nfsExt(filename)
	isVideo := len(p.VideoFrames) > 0 && containsFold(a.config.VideoFrameTypes, ext)
	if isVideo {
		// **finally 语义** —— 无论取帧/上传成败都清理临时分片数据（对照 Java finally），再把错误传播给调用方。
		mergeErr := s3MergeFrames(ctx, a, p, key, parts)
		a.cleanupMergedData(ctx, filename, parts)
		if mergeErr != nil {
			return "", mergeErr
		}
		return relative, nil
	}
	a.cleanupMergedData(ctx, filename, parts)
	return relative, nil
}

// ChunkUploadedNumbers 已上传的分片号（去元数据键 → int32 → size==1 不排序、否则升序）。
// 对照 Rust NasaAwsS3::chunk_uploaded_numbers。
func (a *NasaAwsS3) ChunkUploadedNumbers(ctx context.Context, filename string) ([]int32, error) {
	keys, err := a.store.HKeys(ctx, filename)
	if err != nil {
		return nil, err
	}
	meta := []string{s3MetaKey(filename), s3MetaUploadID(filename)}
	return parseChunkNumbers(keys, meta), nil
}

// cleanupMergedData 合并后清理分片临时数据（对照 Java：chunkDataCache→del(fnd)；否则逐块 removeChunkConsumer）。
func (a *NasaAwsS3) cleanupMergedData(ctx context.Context, filename string, parts []partETag) {
	if a.config.ChunkDataCache {
		_ = a.store.Del(ctx, filename+"_data")
	} else {
		for _, pe := range parts {
			pfnu := filepath.Join(a.s3.ChunkPath, fmt.Sprintf("%s%d", filename, pe.number))
			a.removeChunkNow(pfnu)
		}
	}
}

// dateFormatYMPath 当前时刻的 yyyy/MM 路径（对照 Rust date::format(now_ms, F_YM_PATH)）。
func dateFormatYMPath() (string, error) {
	return nasadate.Format(nasadate.NowMs(), nasadate.FYMPath)
}
