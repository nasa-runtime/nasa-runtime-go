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
	if !managed || !marked || !found || !validChunkConfDigest(digest) {
		return false
	}
	number, canonical := canonicalChunkOrdinal(ordinal)
	return canonical && number <= s3MaxUploadParts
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
	return a.publishDiskChunk(ctx, root, name, body)
}

// publishDiskChunk 业务作用：先持久登记原分片的回收责任，再独占发布完整原正文。
// 参数说明：
// - ctx：登记锁、正文复验及发布的期限。
// - root：原正文和登记所在的同一物理目录。
// - name：固定远端上传和分片序号派生的名称。
// - body：本次申请上传的完整分片，重复时用于复验。
// 返回：原片和清理责任均有持久证据才成功；中断后保留登记供同一原片接续。
func (a *NasaAwsS3) publishDiskChunk(ctx context.Context, root *os.Root, name string, body []byte) error {
	digest := sha256.Sum256(body)
	expected := hex.EncodeToString(digest[:])
	lock, err := lockChunkConf(ctx, root)
	if err != nil {
		return err
	}
	defer lock.Close()
	entries, err := chunkConfRead(root)
	if err != nil {
		return err
	}
	entry := entries[name]
	now := time.Now().UnixMilli()
	if entry.ExpiresAt != 0 && entry.ExpiresAt <= now {
		// 到期后不得重新采用原预约，也不得凭一次业务重试延长期限。
		return chunkErr("S3 暂存分片的原期限已到")
	}
	if entry.Generation != "" && entry.SHA256 != expected {
		return chunkErr("S3 暂存分片与原内容冲突")
	}
	part, err := root.Lstat(name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return ioErr("查验 S3 私有分片失败: %v", err)
	}
	if part != nil {
		// 老登记只在调用方再次提交原字节时取得物理证明，损坏旧片不能冻结新的恢复材料。
		if err := verifyS3DiskChunk(ctx, root, name, body); err != nil {
			return err
		}
	}
	if entry.Generation == "" {
		if err := ctx.Err(); err != nil {
			return err
		}
		token, err := newNFSChunkToken()
		if err != nil {
			return err
		}
		if entry.ExpiresAt == 0 {
			entry.ExpiresAt = now + a.config.ChunkCacheTimeoutMs
		}
		entry.Generation = token
		entry.SHA256 = expected
		entries[name] = entry
		// 先冻结代次、正文摘要和责任，再创建该代次的磁盘文件。
		if err := chunkConfWrite(root, entries); err != nil {
			return err
		}
		a.spawnCleanup(name, entry)
	}
	if err := publishS3DiskChunkBody(ctx, root, name, part, entry, body); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if entry.ExpiresAt <= time.Now().UnixMilli() {
		return chunkErr("S3 暂存分片在发布时已到期")
	}
	return nil
}

// diskChunkGuard 业务作用：将登记代次对应到固定的私有正文链接。
// 参数说明: 无。
// 返回：持有原 inode 的根内名称；只对已复验代次的记录调用。
func (entry chunkConfEntry) diskChunkGuard() string {
	return ".nasa-s3-body-" + entry.Generation
}

// publishS3DiskChunkBody 业务作用：保留代次专属 inode，并只发布指向该 inode 的分片名称。
// 参数说明：
// - ctx：正文写入的期限。
// - root：持有登记锁的暂存根。
// - name：实际分片的稳定名称。
// - part：刚查验的分片文件身份，精确缺失时为 nil。
// - entry：已持久保存的代次及摘要。
// - body：与登记摘要一致的原字节。
// 返回：分片与代次链接一致且目录同步时成功；分片被替换时保留原责任。
func publishS3DiskChunkBody(ctx context.Context, root *os.Root, name string, part os.FileInfo, entry chunkConfEntry, body []byte) error {
	guard := entry.diskChunkGuard()
	proof, err := root.Lstat(guard)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if part != nil {
			// 经正文复验的旧片取得原 inode 链接后才可被本代次移除。
			if err := root.Link(name, guard); err != nil {
				return ioErr("确认 S3 暂存原文件失败: %v", err)
			}
		} else if err := writeS3DiskChunkBody(ctx, root, guard, body); err != nil {
			return err
		}
	case err != nil || !proof.Mode().IsRegular():
		return ioErr("S3 暂存代次文件不可确认")
	case part != nil && !os.SameFile(part, proof):
		return chunkErr("S3 暂存分片物理身份不一致")
	case part == nil:
		// 发布中断后只采用同一代次保留的原正文，不覆盖现有目录项。
		if err := verifyS3DiskChunk(ctx, root, guard, body); err != nil {
			return err
		}
	}
	if part == nil {
		if err := root.Link(guard, name); err != nil {
			return ioErr("发布 S3 私有分片失败: %v", err)
		}
	}
	return syncNFSChunkDirectory(root, ".")
}

// writeS3DiskChunkBody 业务作用：在既有代次下准备完整正文，并在同步后发布私有 inode 链接。
// 参数说明：
// - ctx：原正文写入期限。
// - root：持有登记锁的物理根。
// - guard：已持久登记的唯一代次文件名。
// - body：经计划验证的原正文。
// 返回：完整原正文可用于发布，失败不产生可用分片。
func writeS3DiskChunkBody(ctx context.Context, root *os.Root, guard string, body []byte) error {
	stage := guard + ".pending"
	if err := removeS3DiskRegular(root, stage); err != nil {
		// 崩溃恢复只能释放当前原预约的中间文件，其它状态保留待查。
		return err
	}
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
	if err := root.Link(stage, guard); err != nil {
		return ioErr("发布 S3 暂存代次失败: %v", err)
	}
	return nil
}

// retireS3DiskChunk 业务作用：按原代次的私有 inode 证据释放分片及其准备文件。
// 参数说明：
// - root：持有登记锁的物理暂存根。
// - name：原远端分片的稳定名称。
// - entry：锁内已复验的原代次登记。
// 返回：文件均确认缺席时返回 nil；名称被替换或读取不明时保留恢复责任。
func retireS3DiskChunk(root *os.Root, name string, entry chunkConfEntry) error {
	part, partErr := root.Lstat(name)
	guard := entry.diskChunkGuard()
	proof, proofErr := root.Lstat(guard)
	if (partErr != nil && !errors.Is(partErr, os.ErrNotExist)) ||
		(proofErr != nil && !errors.Is(proofErr, os.ErrNotExist)) {
		return ioErr("无法确认 S3 暂存文件是否存在")
	}
	// 稳定名称存在时必须由同代私有链接证明原 inode，名称和到期时刻都不能单独授权删除。
	if part != nil && (proof == nil || !proof.Mode().IsRegular() || !os.SameFile(part, proof)) {
		return chunkErr("S3 暂存分片物理身份不一致")
	}
	for _, target := range []string{name, guard + ".pending", guard} {
		if err := removeS3DiskRegular(root, target); err != nil {
			return err
		}
	}
	// 先同步实际缺席再退役登记，重启后仍能完成中断时剩余的清理。
	return syncNFSChunkDirectory(root, ".")
}

// removeS3DiskRegular 业务作用：移除已取得清理资格的根内普通文件，拒绝异常目录项。
// 参数说明：
// - root：持有原目标排他权的暂存根。
// - name：由经过复验的原代次确定的名称。
// 返回：文件删除或已缺席时成功；异常类型和文件系统失败时拒绝。
func removeS3DiskRegular(root *os.Root, name string) error {
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return ioErr("S3 暂存清理目标不可确认")
	}
	if err := root.Remove(name); err != nil {
		return ioErr("删除 S3 暂存文件失败: %v", err)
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

// diskMergeEntries 业务作用：在远端合并前记录本次能使用的各片磁盘代次。
// 参数说明：
// - ctx：读取持久登记的期限。
// - object：原物理目标。
// - upload：本次真实远端 uploadId。
// - parts：合并时冻结的远端分片清单，磁盘身份就地补充。
// 返回：成功固定已知分片身份；暂存根不存在时各片没有可用的磁盘证明。
func (a *NasaAwsS3) diskMergeEntries(ctx context.Context, object, upload string, parts []partETag) error {
	root, err := os.OpenRoot(a.s3.ChunkPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return ioErr("打开 S3 暂存根失败: %v", err)
	}
	defer root.Close()
	lock, err := lockChunkConf(ctx, root)
	if err != nil {
		return err
	}
	defer lock.Close()
	entries, err := chunkConfRead(root)
	if err != nil {
		return err
	}
	for i := range parts {
		parts[i].disk = entries[a.diskChunkName(object, upload, parts[i].number)]
	}
	return nil
}

// readDiskChunk 业务作用：在实际根中按同一远端上传及原代次取得分片正文。
// 参数说明：
// - ctx：本地读取原片的期限。
// - object：完成的主对象 key。
// - upload：该主对象合并使用的原 uploadId。
// - part：参与合并的实际分片及预先冻结的磁盘代次。
// 返回：原暂存对象字节，缺失或文件身份不一致时失败。
func (a *NasaAwsS3) readDiskChunk(ctx context.Context, object, upload string, part partETag) ([]byte, error) {
	if part.disk.Generation == "" {
		return nil, chunkErr("S3 暂存分片缺少原代次证据")
	}
	root, err := os.OpenRoot(a.s3.ChunkPath)
	if err != nil {
		return nil, ioErr("打开 S3 暂存根失败: %v", err)
	}
	defer root.Close()
	proof, err := root.Lstat(part.disk.diskChunkGuard())
	if err != nil || !proof.Mode().IsRegular() {
		return nil, ioErr("S3 暂存代次文件不可确认")
	}
	file, err := openS3DiskChunk(root, a.diskChunkName(object, upload, part.number))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	actual, err := file.Stat()
	if err != nil || !os.SameFile(proof, actual) {
		// 派生只允许读取原物理正文，不能从同名替换文件产生业务对象。
		return nil, chunkErr("S3 暂存分片物理身份不一致")
	}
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
	digest := sha256.Sum256(body)
	if hex.EncodeToString(digest[:]) != part.disk.SHA256 {
		return nil, chunkErr("S3 暂存分片与原内容冲突")
	}
	return body, nil
}

// openS3DiskChunk 业务作用：只从受限根采用已校验名称的普通文件，避免读入其它材料。
// 参数说明：
// - root：已取得的物理暂存根。
// - name：已验证的原分片或代次文件名。
// 返回：打开并复验身份的一致文件，调用方负责关闭。
func openS3DiskChunk(root *os.Root, name string) (*os.File, error) {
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
