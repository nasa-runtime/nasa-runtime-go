package naobject

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

const s3DiskChunkPrefix = ".nasa-s3-part-"

// diskChunkName 业务作用：按原物理上传及序号隔离 S3 暂存，原文件名不承担磁盘定位权。
// 参数说明：
// - object：原上传在 S3 上绑定的固定对象 key。
// - upload：该对象的原 uploadId。
// - number：已校验的正分片序号。
// 返回：受限暂存根内独立的单个文件名。
func (a *NasaAwsS3) diskChunkName(object, upload string, number int32) string {
	options := a.client.Options()
	identity := sha256.Sum256([]byte(strconv.Quote(aws.ToString(options.BaseEndpoint)) + "|" +
		strconv.Quote(options.Region) + "|" + strconv.Quote(a.s3.BucketName) + "|" +
		strconv.Quote(object) + "|" + strconv.Quote(upload)))
	return s3DiskChunkPrefix + hex.EncodeToString(identity[:]) + "-" + strconv.FormatInt(int64(number), 10) + ".part"
}

// validS3DiskChunkName 业务作用：仅让受管 S3 暂存身份进入本地文件和清理操作。
// 参数说明：
// - name：由构造逻辑生成或从持久暂存登记读取的单文件名。
// 返回：固定命名空间、完整摘要和规范序号均有效时为真。
func validS3DiskChunkName(name string) bool {
	name, managed := strings.CutPrefix(name, s3DiskChunkPrefix)
	value, marked := strings.CutSuffix(name, ".part")
	digest, ordinal, found := strings.Cut(value, "-")
	if !managed || !marked || !found || len(digest) != sha256.Size*2 {
		return false
	}
	raw, err := hex.DecodeString(digest)
	number, canonical := canonicalChunkOrdinal(ordinal)
	return err == nil && digest == hex.EncodeToString(raw) && canonical && number <= s3MaxUploadParts
}

// stageDiskChunk 业务作用：独占保留指定远端会话的原片正文，供后来派生流程复验读取。
// 参数说明：
// - ctx：本地暂存和摘要查验的期限。
// - name：按原远端会话和序号派生的磁盘名称。
// - body：实际待上传的分片内容。
// 返回：原正文持久保留或重复内容匹配时成功；冲突内容不能取得同一序号。
func (a *NasaAwsS3) stageDiskChunk(ctx context.Context, name string, body []byte) error {
	if err := os.MkdirAll(a.s3.ChunkPath, 0o700); err != nil {
		return ioErr("准备 S3 暂存根失败: %v", err)
	}
	root, err := os.OpenRoot(a.s3.ChunkPath)
	if err != nil {
		return ioErr("打开 S3 暂存根失败: %v", err)
	}
	defer root.Close()
	token, err := newNFSChunkToken()
	if err != nil {
		return err
	}
	stage := ".nasa-s3-stage-" + token
	file, err := root.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return ioErr("创建 S3 私有暂存失败: %v", err)
	}
	defer root.Remove(stage)
	_, err = io.Copy(file, nfsChunkContextReader{
		ctx:    ctx,
		reader: bytes.NewReader(body),
	})
	if err != nil {
		_ = file.Close()
		return ioErr("写入 S3 暂存失败: %v", err)
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return ioErr("同步 S3 暂存失败: %v", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return a.publishDiskChunk(ctx, root, stage, name, body)
}

// publishDiskChunk 业务作用：先持久登记原分片的回收责任，再独占发布完整原正文。
// 参数说明：
// - ctx：登记锁、正文复验及发布的期限。
// - root：原正文和登记所在的同一物理目录。
// - stage：已写入并同步的私有暂存文件名。
// - name：固定远端上传和分片序号派生的名称。
// - body：本次申请上传的完整分片，重复时用于复验。
// 返回：原片和清理责任均有持久证据才成功；中断后保留登记供同一原片接续。
func (a *NasaAwsS3) publishDiskChunk(ctx context.Context, root *os.Root, stage, name string, body []byte) error {
	lock, err := lockChunkConf(ctx, root)
	if err != nil {
		return err
	}
	defer lock.Close()
	entries, err := chunkConfRead(root)
	if err != nil {
		return err
	}
	_, err = root.Lstat(name)
	present := err == nil
	if present {
		// 同序号已有正文时先验证，失败不能改变原片、到期时间或远端内容。
		if err := verifyS3DiskChunk(ctx, root, name, body); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return ioErr("查验 S3 私有分片失败: %v", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := entries[name]
	if deadline == 0 {
		deadline = time.Now().UnixMilli() + a.config.ChunkCacheTimeoutMs
		entries[name] = deadline
		// 先确认回收责任，进程在发布前退出时仅留下可按原截止时间回收的登记。
		if err := chunkConfWrite(root, entries); err != nil {
			return err
		}
		a.spawnCleanup(name, deadline)
	} else if deadline <= time.Now().UnixMilli() {
		return chunkErr("S3 暂存分片的原期限已到")
	}
	if !present {
		// 持有同一根的独占权后才发布原字节，回收不会跨过登记与文件之间的边界。
		if err := root.Link(stage, name); err != nil {
			return ioErr("发布 S3 私有分片失败: %v", err)
		}
	}
	if err := syncNFSChunkDirectory(root, "."); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline <= time.Now().UnixMilli() {
		return chunkErr("S3 暂存分片在发布时已到期")
	}
	return nil
}

// verifyS3DiskChunk 业务作用：确认相同物理序号的重复暂存仍是原内容。
// 参数说明：
// - ctx：读取暂存的期限。
// - root：已打开的受限暂存根。
// - name：固定会话的原分片名称。
// - body：调用方重新提交的分片正文。
// 返回：原文件的长度与 SHA-256 都相符时成功。
func verifyS3DiskChunk(ctx context.Context, root *os.Root, name string, body []byte) error {
	file, err := openS3DiskChunk(root, name)
	if err != nil {
		return err
	}
	defer file.Close()
	digest := sha256.New()
	n, err := io.Copy(digest, io.LimitReader(nfsChunkContextReader{
		ctx:    ctx,
		reader: file,
	}, int64(len(body))+1))
	if err != nil {
		return ioErr("复验 S3 暂存分片失败: %v", err)
	}
	if n != int64(len(body)) || [32]byte(digest.Sum(nil)) != sha256.Sum256(body) {
		return chunkErr("S3 暂存分片与原内容冲突")
	}
	return nil
}

// readDiskChunk 业务作用：在实际暂存根内取得指定远端上传及序号的原正文。
// 参数说明：
// - ctx：本地读取原片的期限。
// - object：完成的主对象 key。
// - upload：该主对象合并使用的原 uploadId。
// - number：参与合并的实际分片序号。
// 返回：原暂存对象字节，缺失或文件身份不一致时失败。
func (a *NasaAwsS3) readDiskChunk(ctx context.Context, object, upload string, number int32) ([]byte, error) {
	root, err := os.OpenRoot(a.s3.ChunkPath)
	if err != nil {
		return nil, ioErr("打开 S3 暂存根失败: %v", err)
	}
	defer root.Close()
	file, err := openS3DiskChunk(root, a.diskChunkName(object, upload, number))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	body, err := io.ReadAll(io.LimitReader(nfsChunkContextReader{
		ctx:    ctx,
		reader: file,
	}, s3MultipartMaxPartBytes+1))
	if err != nil {
		return nil, ioErr("读取 S3 暂存分片失败: %v", err)
	}
	if int64(len(body)) > s3MultipartMaxPartBytes {
		return nil, chunkErr("S3 暂存分片超过容量")
	}
	return body, nil
}

// openS3DiskChunk 业务作用：只从受限根采用同名的受管普通文件，避免读入其它会话材料。
// 参数说明：
// - root：已取得的物理暂存根。
// - name：原远端会话的受管暂存名称。
// 返回：打开并复验身份的一致文件，调用方负责关闭。
func openS3DiskChunk(root *os.Root, name string) (*os.File, error) {
	if !validS3DiskChunkName(name) {
		return nil, chunkErr("S3 暂存分片身份无效")
	}
	before, err := root.Lstat(name)
	if err != nil || !before.Mode().IsRegular() {
		return nil, ioErr("S3 暂存分片不可确认")
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, ioErr("打开 S3 暂存分片失败: %v", err)
	}
	after, err := file.Stat()
	if err != nil || !os.SameFile(before, after) {
		_ = file.Close()
		return nil, ioErr("S3 暂存分片身份已改变")
	}
	return file, nil
}
