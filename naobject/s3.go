package naobject

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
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

// minimum 是 S3 对每个非末尾分片要求的最小字节数。
const minimum int64 = 1024 * 1024 * 5

const s3MaxChunkRetentionMs = int64(math.MaxInt64) / int64(time.Millisecond)

// S3Config 配置对象目标与本地暂存目录，访问凭证由注入的客户端持有。
type S3Config struct {
	// Schema 协议（默认 https）。
	Schema string
	// Endpoint endpoint（如 s3.ap-east-1.amazonaws.com）。
	Endpoint string
	// BucketName bucket 名。
	BucketName string
	// Domain 场景→域名映射；空则用 {default: schema://bucket.endpoint}。
	Domain map[string]string
	// ChunkPath 存放磁盘分片及其过期登记。
	ChunkPath string
	// PublicRead 显式请求 public-read ACL；默认沿用 bucket 权限策略。
	PublicRead bool
}

// DefaultS3Config 业务作用：提供使用 HTTPS 和默认临时目录的 S3 配置起点。
// 参数说明: 无。
// 返回：由宿主继续填充 bucket、端点及访问域名的配置。
func DefaultS3Config() S3Config {
	return S3Config{
		Schema:    "https",
		ChunkPath: filepath.Join(os.TempDir(), "oss_chunks"),
	}
}

// partETag 标识已接收分片及其远端 ETag。
type partETag struct {
	number int32
	etag   string
	disk   chunkConfEntry
}

// NasaAwsS3 使用宿主提供的 S3 客户端、分片缓存与本地暂存发布对象。
type NasaAwsS3 struct {
	config OssConfig
	s3     S3Config
	client *s3.Client
	store  ChunkStore
	domain map[string]string
	disk   s3DiskOwner
}

// 编译期断言：NasaAwsS3 实现 UploadFile。
var _ UploadFile = (*NasaAwsS3)(nil)

// NewNasaAwsS3 业务作用：绑定固定的 S3 目标和分片存储，保留原构造签名供既有调用使用。
// 参数说明：
// - config：暂存方式、分片留存期限和媒体处理策略。
// - s3cfg：目标 bucket、访问域名和暂存目录。
// - client：由宿主配置认证和重试的 S3 客户端。
// - store：记录分片计划和远端回执的缓存。
// 返回：可供宿主初始化暂存清理并提交上传的后端。
func NewNasaAwsS3(config OssConfig, s3cfg S3Config, client *s3.Client, store ChunkStore, _ *NasaNfs) *NasaAwsS3 {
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
		domain: domain,
	}
}

// GetDomain 业务作用：为已保存的对象解析业务场景对应的访问域名。
// 参数说明：
// - scenes：对象访问场景配置键。
// 返回：场景定义的域名，缺省时使用默认域名。
func (a *NasaAwsS3) GetDomain(scenes string) string {
	if d, ok := a.domain[scenes]; ok {
		return d
	}
	return a.domain["default"]
}

// Init 业务作用：启动时为已登记的磁盘分片恢复过期回收。
// 参数说明: 无。
// 返回：登记缺失或已确认的清理任务安排成功时返回 nil；无法读取完整登记时拒绝恢复。
func (a *NasaAwsS3) Init() error {
	if a.config.ChunkDataCache {
		return nil
	}
	root, release, err := a.borrowDiskRoot(false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), s3DiskCleanupPoll)
	defer cancel()
	lock, err := lockChunkConf(ctx, root)
	if err != nil {
		return err
	}
	defer lock.Close()
	if _, err := chunkConfRead(root); err != nil {
		// 读取失败时保留原目录，启动期间不能从部分登记推导回收资格。
		return err
	}
	a.scheduleDiskCleanup(root)
	return nil
}

// s3MetaKey 业务作用：定位原 multipart 上传使用的固定对象 key。
// 参数说明：
// - filename：分片缓存中的上传身份。
// 返回：该上传的对象 key 字段名。
func s3MetaKey(filename string) string {
	return filename + "-key"
}

// s3MetaUploadID 业务作用：定位已知的 S3 multipart 上传凭据。
// 参数说明：
// - filename：分片缓存中的上传身份。
// 返回：该上传的 uploadId 字段名。
func s3MetaUploadID(filename string) string {
	return filename + "-uploadId"
}

// uploadACL 业务作用：统一整对象写入与 multipart 创建的访问权限。
// 参数说明: 无。
// 返回：显式要求公开时返回 public-read，其余情况省略 ACL 以沿用 bucket 权限策略。
func (a *NasaAwsS3) uploadACL() s3types.ObjectCannedACL {
	if a.s3.PublicRead {
		return s3types.ObjectCannedACLPublicRead
	}
	return ""
}

// putObject 业务作用：按配置的访问权限在固定 bucket 中保存完整对象。
// 参数说明：
// - ctx：远端写入的调用期限。
// - key：完整对象的目标 key。
// - body：实际写入的对象正文。
// 返回：S3 确认后成功。远端失败或回包丢失时返回存储错误。
func (a *NasaAwsS3) putObject(ctx context.Context, key string, body []byte) error {
	_, err := a.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(a.s3.BucketName),
		Key:    aws.String(key),
		ACL:    a.uploadACL(),
		Body:   bytes.NewReader(body),
	})
	if err != nil {
		return backendErr("put_object: %v", err)
	}
	return nil
}

// removeS3DiskChunk 业务作用：在分片消费后清理本地文件和过期登记。
// 参数说明：
// - ctx：进入实际登记独占区的期限。
// - root：本次已接纳合并一直持有的原暂存目录。
// - name：无需继续保留的受管分片名称。
// - expected：取得清理责任时观察的原代次。
// 返回：原代次已清理或早已退役时成功，读写及物理冲突时保留记录并报告错误。
func removeS3DiskChunk(ctx context.Context, root *os.Root, name string, expected chunkConfEntry) error {
	if expected.Generation == "" || !validS3DiskChunkName(name) {
		return nil
	}
	lock, err := lockChunkConf(ctx, root)
	if err != nil {
		return err
	}
	defer lock.Close()
	entries, err := chunkConfRead(root)
	if err != nil {
		return err
	}
	// 清理只兑现已取得的原代次责任，后来发布的同名材料不会被旧任务删除。
	if entries[name] != expected {
		return nil
	}
	if err := retireS3DiskChunk(root, name, expected); err != nil {
		return err
	}
	// 删除在登记提交前完成，写入中断时可按同名缺席安全重试。
	delete(entries, name)
	return chunkConfWrite(root, entries)
}

// Upload 业务作用：按对象路径上传完整文件，应用命中的图片处理策略。
// 参数说明：
// - ctx：远端上传的调用期限。
// - data：完整文件字节。
// - filename：用于判定文件类型和扩展名的原文件名。
// - _prefixPath：通用入口提供的宿主文件系统前缀，S3 目标由 bucket 确定。
// - postfixPath：目标对象目录。
// - prefixName：目标对象文件名前缀。
// 返回：确认写入后的相对路径，处理或上传失败时返回错误。
func (a *NasaAwsS3) Upload(ctx context.Context, data []byte, filename, _prefixPath, postfixPath, prefixName string) (string, error) {
	ext := s3Ext(filename)
	key := s3Key(postfixPath, prefixName, ext)
	data, err := a.prepareObjectBody(ext, data)
	if err != nil {
		return "", err
	}
	if err := a.putObject(ctx, key, data); err != nil {
		return "", err
	}
	return s3RelativePath(key), nil
}

// prepareObjectBody 业务作用：在实际出站前完成命中的图片处理，使本地失败不会误报远端未知。
// 参数说明：
// - ext：实际对象目标采用的带点后缀。
// - data：调用方提供的完整待发布正文。
// 返回：可以直接交给 S3 的正文，图片转换失败时拒绝发送。
func (a *NasaAwsS3) prepareObjectBody(ext string, data []byte) ([]byte, error) {
	// 图片配置按 S3 对象实际后缀匹配，命中的后缀须包含点。
	compress := &a.config.ImageCompress
	if imageCompressApplies(compress, ext) {
		if t := selectThreshold(compress.Thresholds, int64(len(data))); t != nil {
			if shouldCompress(t) {
				return compressWithThreshold(data, t)
			}
		}
	}

	return data, nil
}

// UploadParam 业务作用：上传完整文件并按需生成约定的视频帧对象。
// 参数说明：
// - ctx：上传及媒体处理的调用期限。
// - p：源字节、对象位置和派生配置。
// 返回：本次上传路径；已确认主对象的派生失败同时返回路径和逐对象证据。
func (a *NasaAwsS3) UploadParam(ctx context.Context, p UploadParam) (string, error) {
	ext := nfsExt(p.Filename)
	isVideo := len(p.VideoFrames) > 0 && containsFold(a.config.VideoFrameTypes, ext)
	if isVideo {
		frames, err := planVideoFrames(p.VideoFrames)
		if err != nil {
			return "", err
		}
		if err := validateVideoInputSize(int64(len(p.Data))); err != nil {
			return "", err
		}
		if !validNFSFileComponent(p.PrefixName) {
			return "", chunkErr("S3 视频主对象名称需要独立文件名")
		}
		p.VideoFrames = frames
		return s3UploadWithFrames(ctx, a, p)
	}
	return a.Upload(ctx, p.Data, p.Filename, p.PrefixPath, p.PostfixPath, p.PrefixName)
}

// ChunkUpload 业务作用：在确认原分片计划后上传一个 S3 multipart 分片并记录远端回执。
// 参数说明：
// - ctx：本次缓存与 S3 调用期限。
// - chunk：原文件标识、总片数、分片序号及实际片正文。
// 返回：远端分片回执和所需暂存记录确认后成功；出站未知时保留原计划与 uploadId。
func (a *NasaAwsS3) ChunkUpload(ctx context.Context, chunk Chunk) error {
	if chunk.Chunks <= 0 || chunk.Chunks > s3MaxUploadParts || chunk.Number < 1 || chunk.Number > chunk.Chunks ||
		int64(len(chunk.Param.Data)) > s3MultipartMaxPartBytes ||
		a.config.ChunkCacheTimeoutMs <= 0 || a.config.ChunkCacheTimeoutMs > s3MaxChunkRetentionMs {
		return chunkErr("S3 分片序号、总数或保留期限无效")
	}
	if chunk.Number < chunk.Chunks && int64(len(chunk.Param.Data)) < minimum {
		// 所有非末尾分片都须在出站前符合 S3 的大小要求，拒绝路径不留下远端会话。
		return chunkErr("S3 非末尾分片必须至少为 5 MiB")
	}
	var diskRoot *os.Root
	if !a.config.ChunkDataCache {
		if err := ctx.Err(); err != nil {
			return err
		}
		root, release, err := a.borrowDiskRoot(true)
		if err != nil {
			return err
		}
		defer release()
		diskRoot = root
	}
	filename := chunk.Param.Filename
	if err := a.reserveChunkPlan(ctx, filename, chunk.Chunks); err != nil {
		return err
	}
	number := chunk.Number
	numberS := strconv.Itoa(int(number))
	fnk := s3MetaKey(filename)
	fnu := s3MetaUploadID(filename)

	data := chunk.Param.Data
	// 重用已登记对象 key，使同一上传的后续分片可定位原远端目标。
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

	// 已记录远端会话时继续使用其 uploadId，避免改变已接收分片的绑定。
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
			ACL:    a.uploadACL(),
		})
		if err != nil {
			return backendErr("create_multipart_upload: %v", err)
		}
		if aws.ToString(resp.UploadId) == "" {
			// 缺失 uploadId 时保留已登记计划，禁止凭空构造远端会话回执。
			return backendErr("S3 创建分片上传缺少有效 uploadId")
		}
		uploadID = *resp.UploadId
		if err := a.store.HSet(ctx, filename, fnu, []byte(uploadID)); err != nil {
			return err
		}
	}

	if diskRoot != nil {
		// 先固定本地派生所需的原字节，失败不能改变同序号的远端内容。
		if err := a.publishDiskChunk(ctx, diskRoot, a.diskChunkName(key, uploadID, number), data); err != nil {
			return err
		}
	}

	resp, err := a.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:     aws.String(a.s3.BucketName),
		Key:        aws.String(key),
		UploadId:   aws.String(uploadID),
		PartNumber: aws.Int32(number),
		Body:       bytes.NewReader(data),
	})
	if err != nil {
		// 远端可能已经接收本片。原上传与前序分片仍是查证和重投的唯一定位。
		return backendErr("upload_part: %v", err)
	}
	etag := aws.ToString(resp.ETag)
	if etag == "" {
		return backendErr("S3 分片缺少有效 ETag")
	}

	if err := a.store.HSet(ctx, filename, numberS, []byte(etag)); err != nil {
		return err
	}
	if err := a.store.Expire(ctx, filename, a.config.ChunkCacheTimeoutMs); err != nil {
		return err
	}

	// 使用缓存模式时按原分片身份保留派生读取材料。
	if a.config.ChunkDataCache {
		fnd := filename + "_data"
		if err := a.store.HSet(ctx, fnd, numberS, data); err != nil {
			return err
		}
		if err := a.store.Expire(ctx, fnd, a.config.ChunkCacheTimeoutMs); err != nil {
			return err
		}
	}
	return nil
}

// ChunkMerge 业务作用：只将完整覆盖原分片计划的已确认 ETag 发送到 S3 合并。
// 参数说明：
// - ctx：本次合并和派生处理范围。
// - p：原上传定位与可选视频派生配置。
// 返回：完整对象确认后的相对路径。视频部分完成时附逐对象证据，远端结局未知时保留原上传事实。
func (a *NasaAwsS3) ChunkMerge(ctx context.Context, p UploadParam) (string, error) {
	isVideo := len(p.VideoFrames) > 0 && containsFold(a.config.VideoFrameTypes, nfsExt(p.Filename))
	if isVideo {
		frames, err := planVideoFrames(p.VideoFrames)
		if err != nil {
			return "", err
		}
		// 完成 multipart 后不能回到原会话，完整派生声明须在任何远端变更前确认。
		p.VideoFrames = frames
	}
	var diskRoot *os.Root
	if !a.config.ChunkDataCache {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		root, release, err := a.borrowDiskRoot(true)
		if err != nil {
			return "", err
		}
		defer release()
		diskRoot = root
	}
	filename := p.Filename
	fnk := s3MetaKey(filename)
	fnu := s3MetaUploadID(filename)

	all, err := a.store.HGetAll(ctx, filename)
	if err != nil {
		return "", err
	}
	uidB, ok := all[fnu]
	if !ok || len(uidB) == 0 {
		return "", chunkErr("S3 上传缺少原 uploadId")
	}
	uploadID := string(uidB)
	keyB, ok := all[fnk]
	if !ok || len(keyB) == 0 {
		return "", chunkErr("S3 上传缺少原对象 key")
	}
	key := string(keyB)
	countField := s3MetaChunks(filename)
	count, valid := canonicalChunkOrdinal(string(all[countField]))
	if !valid || count > s3MaxUploadParts || len(all) != int(count)+3 {
		// 远端可接受部分合法 ETag 列表，完整性必须由本地冻结计划先行证明。
		return "", chunkErr("S3 实际分片与完整上传计划不一致")
	}

	parts := make([]partETag, 0, count)
	completed := make([]s3types.CompletedPart, 0, count)
	for number := int32(1); number <= count; number++ {
		tag := all[strconv.Itoa(int(number))]
		if len(tag) == 0 {
			// 只有每个确切十进制序号都存在且有远端回执，才取得完成上传的资格。
			return "", chunkErr("S3 上传计划中的分片缺少有效 ETag")
		}
		etag := string(tag)
		parts = append(parts, partETag{
			number: number,
			etag:   etag,
		})
		completed = append(completed, s3types.CompletedPart{
			PartNumber: aws.Int32(number),
			ETag:       aws.String(etag),
		})
	}

	if diskRoot != nil {
		// 在发出不可逆的远端完成前冻结本次派生及清理所用的磁盘代次。
		if err := a.diskMergeEntries(ctx, diskRoot, key, uploadID, parts); err != nil {
			return "", err
		}
	}
	var videoFile *os.File
	var videoReport *VideoCompletionError
	if isVideo {
		// 只有完整原片已组装到同一个有界文件时才消耗原远端上传会话。
		file, release, err := assembleS3Video(ctx, a, diskRoot, p, key, uploadID, parts)
		if err != nil {
			return "", err
		}
		defer release()
		videoFile = file
		month, err := dateFormatYMPath()
		if err != nil {
			return "", err
		}
		videoReport = newS3VideoCompletion(key, fileName(key), month, p.VideoFrames)
		if err := ctx.Err(); err != nil {
			return "", err
		}
		videoReport.Main.State = VideoObjectUnknown
		videoReport.CleanupPending = true
	}
	_, err = a.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(a.s3.BucketName),
		Key:             aws.String(key),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &s3types.CompletedMultipartUpload{Parts: completed},
	})
	if err != nil {
		if videoReport != nil {
			videoReport.Cause = backendErr("complete_multipart_upload: %v", err)
			return "", videoReport
		}
		return "", backendErr("complete_multipart_upload: %v", err)
	}

	relative := s3RelativePath(key)
	if videoReport != nil {
		videoReport.Main.State = VideoObjectConfirmed
		// 已完成主体时，帧结局和主对象分别确认；有帧待查时保留全部原分片及定位责任。
		if err := s3MergeFrames(ctx, a, videoFile, p, videoReport); err != nil {
			videoReport.Cause = err
			return relative, videoReport
		}
		if err := a.cleanupMergedData(ctx, diskRoot, filename, key, uploadID, parts); err != nil {
			videoReport.Cause = err
			return relative, videoReport
		}
		if err := a.store.Del(ctx, filename); err != nil {
			videoReport.Cause = err
			return relative, videoReport
		}
		return relative, nil
	}
	// 明确完成后退役原计划与 ETag，后续同名上传不能采用已完成会话的回执。
	if err := a.store.Del(ctx, filename); err != nil {
		return "", err
	}

	_ = a.cleanupMergedData(ctx, diskRoot, filename, key, uploadID, parts)
	return relative, nil
}

// ChunkUploadedNumbers 业务作用：观察当前 S3 上传缓存保存的物理分片序号。
// 参数说明：
// - ctx：本次只读观察的期限。
// - filename：要观察的原上传身份。
// 返回：规范的升序序号，字段非法时返回错误。
func (a *NasaAwsS3) ChunkUploadedNumbers(ctx context.Context, filename string) ([]int32, error) {
	keys, err := a.store.HKeys(ctx, filename)
	if err != nil {
		return nil, err
	}
	meta := [3]string{
		s3MetaKey(filename),
		s3MetaUploadID(filename),
		s3MetaChunks(filename),
	}
	var parts []int32
	for _, field := range keys {
		if field == meta[0] || field == meta[1] || field == meta[2] {
			continue
		}
		number, valid := canonicalChunkOrdinal(field)
		if !valid || number > s3MaxUploadParts {
			return nil, chunkErr("S3 分片缓存包含无效序号")
		}
		parts = append(parts, number)
	}
	sort.Slice(parts, func(i, j int) bool {
		return parts[i] < parts[j]
	})
	return parts, nil
}

// cleanupMergedData 业务作用：在上传完成后释放按配置保留的原片正文。
// 参数说明：
// - ctx：清理缓存的调用期限。
// - root：原合并借用的磁盘暂存目录，缓存模式为空。
// - filename：已完成上传的缓存身份。
// - key：S3 上的实际完成对象。
// - uploadID：已经用于合并的原远端会话。
// - parts：实际参与合并的分片记录。
// 返回：已释放原片时成功，仍有磁盘或缓存清理责任时返回错误。
func (a *NasaAwsS3) cleanupMergedData(ctx context.Context, root *os.Root, filename, key, uploadID string, parts []partETag) error {
	if a.config.ChunkDataCache {
		return a.store.Del(ctx, filename+"_data")
	}
	var result error
	for _, pe := range parts {
		result = errors.Join(result, removeS3DiskChunk(ctx, root, a.diskChunkName(key, uploadID, pe.number), pe.disk))
	}
	return result
}

// dateFormatYMPath 业务作用：为按月份归档的上传对象生成时间目录。
// 参数说明: 无。
// 返回：当前月份的 yyyy/MM 目录，时间格式化失败时返回错误。
func dateFormatYMPath() (string, error) {
	return nasadate.Format(nasadate.NowMs(), nasadate.FYMPath)
}
