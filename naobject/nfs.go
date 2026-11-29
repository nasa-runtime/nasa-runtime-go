package naobject

import (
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

// Upload 业务作用：为完整文件分配不覆盖已有对象的名称，按需要压缩后落盘。
// 参数说明：
// - ctx：本次上传的调用范围，文件写入由宿主文件系统承担。
// - data：完整文件正文。
// - filename：用于确定内容后缀的原文件名。
// - prefixPath：宿主提供的落盘根。
// - postfixPath：对象的目标子目录。
// - prefixName：新文件的业务名称前缀。
// 返回：正文写入成功后的相对路径；占用名称后发生写入失败时由宿主清理原占位。
func (n *NasaNfs) Upload(ctx context.Context, data []byte, filename, prefixPath, postfixPath, prefixName string) (string, error) {
	ext := nfsExt(filename) // **不含点**且小写（无点取整名）
	folder := prefixPath + postfixPath
	if err := os.MkdirAll(folder, 0o755); err != nil {
		return "", ioErr("mkdir %s: %v", folder, err)
	}

	// 用文件系统的独占创建保护已有对象，并发同名上传分别取得不同文件名。
	var newFilename, fullPath string
	var f *os.File
	for i := 0; i < int(^uint32(0)>>1); i++ {
		suffix := ""
		if i != 0 {
			suffix = fmt.Sprintf("(%d)", i)
		}
		newFilename = fmt.Sprintf("%s%s.%s", prefixName, suffix, ext)
		fullPath = filepath.Join(folder, newFilename)
		var err error
		f, err = os.OpenFile(fullPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err == nil {
			break // 原子占名成功
		}
		if os.IsExist(err) {
			continue // 该名已被占，换下一个 (i) 后缀
		}
		return "", ioErr("create %s: %v", fullPath, err)
	}
	if f == nil {
		// 原目录已耗尽候选名称时停止上传，不能覆盖其中任何对象。
		return "", ioErr("无法为 %s 分配唯一文件名（去重后缀耗尽）", prefixName)
	}
	_ = f.Close() // 仅占名，下面统一用 WriteFile 写内容（覆盖空占位文件）
	relativePath := postfixPath + "/" + newFilename

	compress := &n.config.ImageCompress
	if imageCompressApplies(compress, ext) { // 用**不含点** ext（NFS 正常压缩）
		if t := selectThreshold(compress.Thresholds, int64(len(data))); t != nil {
			if shouldCompress(t) {
				out, err := compressWithThreshold(data, t)
				if err != nil {
					return "", err
				}
				if err := os.WriteFile(fullPath, out, 0o644); err != nil {
					return "", ioErr("write %s: %v", fullPath, err)
				}
				return relativePath, nil
			}
		}
	}

	if err := os.WriteFile(fullPath, data, 0o644); err != nil {
		return "", ioErr("write %s: %v", fullPath, err)
	}
	return relativePath, nil
}

// UploadParam 业务作用：保存完整文件，并对宿主允许的媒体类型生成请求的派生帧。
// 参数说明：
// - ctx：本次上传和派生工作的调用范围。
// - p：源正文、目标信息及可选视频帧配置。
// 返回：主文件及所需派生工作完成时返回相对路径。派生失败保留已经写入的主文件。
func (n *NasaNfs) UploadParam(ctx context.Context, p UploadParam) (string, error) {
	relative, err := n.Upload(ctx, p.Data, p.Filename, p.PrefixPath, p.PostfixPath, p.PrefixName)
	if err != nil {
		return "", err
	}
	if len(p.VideoFrames) == 0 {
		return relative, nil
	}
	ext := nfsExt(p.Filename)
	if !containsFold(n.config.VideoFrameTypes, ext) {
		return relative, nil // 非视频类型 → 忽略 frames
	}
	// 派生帧读取已经成功写入的主文件，派生失败不会撤销主文件。
	videoPath := p.PrefixPath + relative
	for i := range p.VideoFrames {
		if _, err := frameToPic(ctx, videoPath, &p.VideoFrames[i]); err != nil {
			return "", err
		}
	}
	return relative, nil
}

// ChunkUpload 业务作用：保存固定分片计划中的一个规范位置，保持已有合法分片的重复接收语义。
// 参数说明：
// - ctx：调用方的请求期限。
// - chunk：文件身份、总片数、从一开始的分片序号及正文。
// 返回：合法分片保存或已存在时成功；序号、总数或原分片计划冲突时拒绝写入。
func (n *NasaNfs) ChunkUpload(ctx context.Context, chunk Chunk) error {
	if chunk.Number < 1 || chunk.Number > chunk.Chunks {
		// 超出原计划的片不能进入缓存，否则可能被当作缺席位置的替代证据。
		return chunkErr("分片序号超出总片数范围")
	}
	filename := chunk.Param.Filename
	number := strconv.Itoa(int(chunk.Number))
	meta := nfsMetaFields(filename)
	fnc, fnPre, fnPost := meta[0], meta[1], meta[2]
	count, err := n.store.HGet(ctx, filename, fnc)
	if err != nil {
		return err
	}
	if count != nil && string(count) != strconv.Itoa(int(chunk.Chunks)) {
		// 已有计划的总片数也是重复上传的合同，旧分片不能授权另一个计划。
		return chunkErr("分片总数与已有上传计划不一致")
	}
	if v, err := n.store.HGet(ctx, filename, number); err != nil {
		return err
	} else if v != nil {
		if count == nil {
			// 缺少计划的孤立分片不能证明此请求已完成上传。
			return chunkErr("已有分片缺少上传计划")
		}
		return nil
	}
	if count == nil {
		// 借助原位置记录把后续分片限制在首次声明的总片数内。
		if err := n.store.HSet(ctx, filename, fnPre, []byte(chunk.Param.PrefixPath)); err != nil {
			return err
		}
		if err := n.store.HSet(ctx, filename, fnPost, []byte(chunk.Param.PostfixPath)); err != nil {
			return err
		}
		if err := n.store.HSet(ctx, filename, fnc, []byte(strconv.Itoa(int(chunk.Chunks)))); err != nil {
			return err
		}
	}
	// 分片 bytes。
	if err := n.store.HSet(ctx, filename, number, chunk.Param.Data); err != nil {
		return err
	}
	// 未 merge 则保 24h。
	return n.store.Expire(ctx, filename, expire24hMs)
}

// ChunkMerge 业务作用：先核对分片完整覆盖原计划，再把已写完的文件一次性发布到目标路径。
// 参数说明：
// - ctx：当前合并的请求范围。
// - p：待合并的文件身份与可选视频派生请求。
// 返回：发布及所需后续处理完成后的相对路径。发布前失败仅撤销暂存；清理或派生失败保留已发布对象。
func (n *NasaNfs) ChunkMerge(ctx context.Context, p UploadParam) (string, error) {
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
	chunks, valid := canonicalNFSChunkOrdinal(string(cb))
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
	if err := n.writeChunkFile(ctx, filename, staged, numbers); err != nil {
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
	// 只有完整对象可见后才清理源片。此处失败仍保留已发布对象。
	if err := n.store.Del(ctx, filename); err != nil {
		return "", err
	}

	// 派生工作使用已完成的主文件。
	if len(p.VideoFrames) > 0 {
		videoPath := prefixPath + relative
		for i := range p.VideoFrames {
			if _, err := frameToPic(ctx, videoPath, &p.VideoFrames[i]); err != nil {
				return "", err
			}
		}
	}
	return relative, nil
}

// writeChunkFile 业务作用：在本次私有目录按原顺序写完并同步所有分片，供完整发布。
// 参数说明：
// - ctx：本次读取和写入的取消范围。
// - filename：分片缓存中原计划的文件身份。
// - path：当前合并专有的暂存文件路径。
// - numbers：已复验完整且有序的分片序号。
// 返回：正文写入、同步和关闭都成功时返回 nil，失败保留源片供后续处理。
func (n *NasaNfs) writeChunkFile(ctx context.Context, filename, path string, numbers []int32) (resultErr error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o666)
	if err != nil {
		return ioErr("create merge payload: %v", err)
	}
	defer func() {
		if err := f.Close(); err != nil && resultErr == nil {
			resultErr = ioErr("close merge payload: %v", err)
		}
	}()
	for _, number := range numbers {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, err := n.store.HGet(ctx, filename, strconv.Itoa(int(number)))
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
		number, valid := canonicalNFSChunkOrdinal(key)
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

// canonicalNFSChunkOrdinal 业务作用：防止分片总数和物理序号通过字面别名或整数截断指向不同位置。
// 参数说明：
// - raw：分片缓存持久化的十进制字段名或总数。
// 返回：规范的正 int32 及有效标记，非法输入不产生分片身份。
func canonicalNFSChunkOrdinal(raw string) (int32, bool) {
	value, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || value <= 0 || strconv.FormatInt(value, 10) != raw {
		return 0, false
	}
	return int32(value), true
}

// parseChunkNumbers 业务作用：从已有分片缓存提取供上传进度使用的数字字段。
// 参数说明：
// - keys：分片缓存的实际字段集合。
// - meta：调用方保留的固定元数据字段。
// 返回：按升序排列的兼容进度序号，跳过元数据及不可解析字段。
func parseChunkNumbers(keys, meta []string) []int32 {
	metaSet := make(map[string]struct{}, len(meta))
	for _, m := range meta {
		metaSet[m] = struct{}{}
	}
	var nums []int32
	for _, k := range keys {
		if _, isMeta := metaSet[k]; isMeta {
			continue
		}
		if n, err := strconv.Atoi(k); err == nil {
			nums = append(nums, int32(n))
		}
	}
	if len(nums) != 1 {
		sort.Slice(nums, func(i, j int) bool {
			return nums[i] < nums[j]
		})
	}
	return nums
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
