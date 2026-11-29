package naobject

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// expire24hMs 固定未合并分片的缓存保留期限。
const expire24hMs int64 = 1000 * 60 * 60 * 24

// NasaNfs 将完整文件写入宿主文件系统，分片在合并前由 ChunkStore 保管。
type NasaNfs struct {
	config OssConfig
	store  ChunkStore
}

var _ UploadFile = (*NasaNfs)(nil)

// NewNasaNfs 业务作用：绑定本地对象上传配置与宿主负责的分片缓存。
// 参数说明：
// - config：完整文件的图片压缩与视频处理配置。
// - store：保存待合并分片的实际缓存。
// 返回：使用上述依赖的上传器，连接与存储责任仍属宿主。
func NewNasaNfs(config OssConfig, store ChunkStore) *NasaNfs {
	return &NasaNfs{
		config: config,
		store:  store,
	}
}

// nfsMetaFields 业务作用：定位缓存中属于原文件计划的三个固定元数据字段。
// 参数说明：
// - filename：与该分片缓存共同使用的原文件身份。
// 返回：依次提供分片总数、宿主根及目标子目录的字段名。
func nfsMetaFields(filename string) [3]string {
	return [3]string{
		filename + "-chunks",
		filename + "-prefixPath",
		filename + "-postfixPath",
	}
}

// UploadParam 业务作用：保存完整文件，并对宿主允许的媒体类型生成请求的派生帧。
// 参数说明：
// - ctx：本次上传和派生工作的调用范围。
// - p：源正文、目标信息及可选视频帧配置。
// 返回：主文件已发布时返回相对路径；派生失败时提供已确认、未知及待处理的逐对象证据。
func (n *NasaNfs) UploadParam(ctx context.Context, p UploadParam) (string, error) {
	var frames []VideoFrame
	if len(p.VideoFrames) != 0 && containsFold(n.config.VideoFrameTypes, nfsExt(p.Filename)) {
		plan, err := planVideoFrames(p.VideoFrames)
		if err != nil {
			return "", err
		}
		if err := validateVideoInputSize(int64(len(p.Data))); err != nil {
			return "", err
		}
		frames = plan
	}
	relative, err := n.Upload(ctx, p.Data, p.Filename, p.PrefixPath, p.PostfixPath, p.PrefixName)
	if len(frames) == 0 || relative == "" {
		return relative, err
	}
	report := newNFSVideoCompletion(relative, frames)
	if err != nil {
		report.Main.State = VideoObjectUnknown
		report.Cause = err
		return relative, report
	}
	report.Main.State = VideoObjectConfirmed
	// 主文件的独占发布已确认，派生失败须带回原文件与先前各帧的事实。
	if err := publishNFSVideoFrames(ctx, p.PrefixPath, frames, report); err != nil {
		report.Cause = err
		return relative, report
	}
	return relative, nil
}

// ChunkUpload 业务作用：为固定上传计划保存一个规范分片，重复请求复验原目标和正文。
// 参数说明：
// - ctx：调用方的请求期限。
// - chunk：文件身份、总片数、从一开始的分片序号及正文。
// 返回：新分片保存或相同正文重复时成功；序号、目标、总数或正文冲突时拒绝写入。
func (n *NasaNfs) ChunkUpload(ctx context.Context, chunk Chunk) error {
	if chunk.Number < 1 || chunk.Number > chunk.Chunks {
		// 超出原计划的片不能进入缓存，否则可能被当作缺席位置的替代证据。
		return chunkErr("分片序号超出总片数范围")
	}
	if redis, ok := n.store.(*RedisChunkStore); ok {
		return redis.writeNFSChunk(ctx, chunk)
	}
	return n.writeNFSChunkWithStore(ctx, chunk)
}

// writeNFSChunkWithStore 业务作用：用宿主串行调用的自定义缓存核对原计划并保存单一分片。
// 参数说明：
// - ctx：当前分片上传的期限。
// - chunk：已复验序号和总片数的上传数据。
// 返回：首次分片保存或相同原文重放时成功；已有数据或目标冲突时不写。
func (n *NasaNfs) writeNFSChunkWithStore(ctx context.Context, chunk Chunk) error {
	filename := chunk.Param.Filename
	number := strconv.Itoa(int(chunk.Number))
	meta := nfsMetaFields(filename)
	expected := [3]string{
		strconv.Itoa(int(chunk.Chunks)),
		chunk.Param.PrefixPath,
		chunk.Param.PostfixPath,
	}
	count, err := n.store.HGet(ctx, filename, meta[0])
	if err != nil {
		return err
	}
	if count != nil {
		if string(count) != expected[0] {
			return chunkErr("分片总数与已有上传计划不一致")
		}
		for i := 1; i < len(meta); i++ {
			actual, err := n.store.HGet(ctx, filename, meta[i])
			if err != nil {
				return err
			}
			if actual == nil || string(actual) != expected[i] {
				return chunkErr("分片目标位置与已有上传计划不一致")
			}
		}
		data, err := n.store.HGet(ctx, filename, number)
		if err != nil {
			return err
		}
		if data != nil {
			// 重复序号仍须证明正文一致，不能覆盖原片或延长原窗口。
			if !bytes.Equal(data, chunk.Param.Data) {
				return chunkErr("分片正文与已有序号不一致")
			}
			return nil
		}
	} else {
		keys, err := n.store.HKeys(ctx, filename)
		if err != nil {
			return err
		}
		if len(keys) != 0 {
			// 缺少计划的孤立分片不能由新目标采用。
			return chunkErr("已有分片缺少完整上传计划")
		}
		// 先写目标位置，再发布分片总数。缺少目标元数据的写入不能继续接收分片。
		for _, i := range []int{1, 2, 0} {
			if err := n.store.HSet(ctx, filename, meta[i], []byte(expected[i])); err != nil {
				return err
			}
		}
	}
	if err := n.store.HSet(ctx, filename, number, chunk.Param.Data); err != nil {
		return err
	}
	return n.store.Expire(ctx, filename, expire24hMs)
}

// ChunkMerge 业务作用：先核对分片完整覆盖原计划，再把已写完的文件一次性发布到目标路径。
// 参数说明：
// - ctx：当前合并的请求范围。
// - p：待合并的文件身份与可选视频派生请求。
// 返回：发布及所需后续处理完成后的相对路径。派生声明先行核对；清理或执行失败保留已发布对象。
func (n *NasaNfs) ChunkMerge(ctx context.Context, p UploadParam) (string, error) {
	frames, err := planVideoFrames(p.VideoFrames)
	if err != nil {
		return "", err
	}
	filename := p.Filename
	meta := nfsMetaFields(filename)
	fnc, fnPre, fnPost := meta[0], meta[1], meta[2]

	cb, err := n.store.HGet(ctx, filename, fnc)
	if err != nil {
		return "", err
	}
	if cb == nil {
		return "", chunkErr("%s 的切片不存在", filename)
	}
	chunks, valid := canonicalChunkOrdinal(string(cb))
	if !valid {
		return "", chunkErr("上传计划总片数无效")
	}
	numbers, err := n.ChunkUploadedNumbers(ctx, filename)
	if err != nil {
		return "", err
	}
	if len(numbers) != int(chunks) {
		// 分片数量必须与原计划完全一致，不能把额外位置拼入业务对象。
		return "", chunkErr("实际分片数与上传计划不一致")
	}
	for index, number := range numbers {
		if int(number) != index+1 {
			// 数量相等仍可能缺少一个预期位置，必须在任何文件操作之前复验完整序列。
			return "", chunkErr("实际分片序号未完整覆盖上传计划")
		}
	}

	readStr := func(field string) (string, error) {
		b, err := n.store.HGet(ctx, filename, field)
		if err != nil {
			return "", err
		}
		return string(b), nil
	}
	prefixPath, err := readStr(fnPre)
	if err != nil {
		return "", err
	}
	postfixPath, err := readStr(fnPost)
	if err != nil {
		return "", err
	}
	folder := prefixPath + postfixPath
	if err := os.MkdirAll(folder, 0o755); err != nil {
		return "", ioErr("mkdir: %v", err)
	}

	// 保留原文件扩展名以维持合并结果的内容类型。
	ext := ""
	if i := strings.LastIndexByte(filename, '.'); i >= 0 {
		ext = filename[i:]
	}
	relative := fmt.Sprintf("%s/%s%s", postfixPath, random16(), ext)
	mergePath := prefixPath + relative

	// 私有暂存位于目标所在文件系统，读取中断时仅回收该次暂存。
	stagingDir, err := os.MkdirTemp(folder, ".nfs-merge-")
	if err != nil {
		return "", ioErr("create merge staging: %v", err)
	}
	staged := filepath.Join(stagingDir, "payload")
	defer func() {
		_ = os.Remove(staged)
		_ = os.Remove(stagingDir)
	}()
	if err := n.writeChunkFile(ctx, filename, staged, numbers, len(frames) > 0); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		// 已取消的合并不取得发布权，即使此时暂存文件恰好已经写完。
		return "", err
	}
	// 同一文件系统用独占链接发布已同步且关闭的完整文件，目标同名时保护已有对象。
	if err := os.Link(staged, mergePath); err != nil {
		return "", ioErr("publish merged file: %v", err)
	}
	if len(frames) > 0 {
		report := newNFSVideoCompletion(relative, frames)
		report.Main.State = VideoObjectConfirmed
		report.CleanupPending = true
		// 派生与主文件的确认分开，全部帧交付之前保留原缓存分片。
		if err := publishNFSVideoFrames(ctx, prefixPath, frames, report); err != nil {
			report.Cause = err
			return relative, report
		}
		if err := n.store.Del(ctx, filename); err != nil {
			report.Cause = err
			return relative, report
		}
		return relative, nil
	}
	// 完整非视频对象可见后清理缓存，失败时原文件继续保留。
	if err := n.store.Del(ctx, filename); err != nil {
		return "", err
	}
	return relative, nil
}

// writeChunkFile 业务作用：在本次私有目录按原顺序写完并同步所有分片，供完整发布。
// 参数说明：
// - ctx：本次读取和写入的取消范围。
// - filename：分片缓存中原计划的文件身份。
// - path：当前合并专有的暂存文件路径。
// - numbers：已复验完整且有序的分片序号。
// - video：为 true 时所有分片共享一份派生输入预算。
// 返回：正文写入、同步和关闭都成功时返回 nil，失败保留源片供后续处理。
func (n *NasaNfs) writeChunkFile(ctx context.Context, filename, path string, numbers []int32, video bool) (resultErr error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o666)
	if err != nil {
		return ioErr("create merge payload: %v", err)
	}
	defer func() {
		if err := f.Close(); err != nil && resultErr == nil {
			resultErr = ioErr("close merge payload: %v", err)
		}
	}()
	remaining := int64(maxVideoSourceBytes)
	for _, number := range numbers {
		if err := ctx.Err(); err != nil {
			return err
		}
		var data []byte
		var err error
		if video {
			data, err = readVideoChunk(ctx, n.store, filename, number, remaining)
		} else {
			data, err = n.store.HGet(ctx, filename, strconv.Itoa(int(number)))
		}
		if err != nil {
			return err
		}
		if data == nil {
			// 分片可能在枚举之后过期，缺少任一源片都必须放弃本次暂存。
			return chunkErr("缺分片 %d", number)
		}
		if _, err := f.Write(data); err != nil {
			return ioErr("write merge payload: %v", err)
		}
		if video {
			remaining -= int64(len(data))
		}
	}
	if video {
		if err := validateVideoInputSize(maxVideoSourceBytes - remaining); err != nil {
			return err
		}
	}
	if err := f.Sync(); err != nil {
		return ioErr("sync merge payload: %v", err)
	}
	return nil
}

// ChunkUploadedNumbers 业务作用：从 NFS 分片缓存读取可用于合并复验的规范物理序号。
// 参数说明：
// - ctx：本次只读观察期限。
// - filename：原分片缓存使用的文件身份。
// 返回：升序分片号。目录中出现其它命名或非法序号时返回错误，禁止将其作为覆盖证据。
func (n *NasaNfs) ChunkUploadedNumbers(ctx context.Context, filename string) ([]int32, error) {
	keys, err := n.store.HKeys(ctx, filename)
	if err != nil {
		return nil, err
	}
	meta := nfsMetaFields(filename)
	var numbers []int32
	for _, key := range keys {
		if key == meta[0] || key == meta[1] || key == meta[2] {
			continue
		}
		number, valid := canonicalChunkOrdinal(key)
		if !valid {
			// 别名和越界值不能折叠为另一物理片号后被合并。
			return nil, chunkErr("分片缓存包含无效序号")
		}
		numbers = append(numbers, number)
	}
	sort.Slice(numbers, func(i, j int) bool {
		return numbers[i] < numbers[j]
	})
	return numbers, nil
}

// canonicalChunkOrdinal 业务作用：防止分片总数和物理序号通过字面别名或整数截断指向不同位置。
// 参数说明：
// - raw：分片缓存持久化的十进制字段名或总数。
// 返回：规范的正 int32 及有效标记，非法输入不产生分片身份。
func canonicalChunkOrdinal(raw string) (int32, bool) {
	value, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || value <= 0 || strconv.FormatInt(value, 10) != raw {
		return 0, false
	}
	return int32(value), true
}

// containsFold 业务作用：匹配配置允许的视频后缀以决定是否启动派生工作。
// 参数说明：
// - list：宿主允许的视频扩展名。
// - target：从文件名提取的小写扩展名。
// 返回：配置包含该扩展名时为真。
func containsFold(list []string, target string) bool {
	for _, s := range list {
		if strings.ToLower(s) == target {
			return true
		}
	}
	return false
}
