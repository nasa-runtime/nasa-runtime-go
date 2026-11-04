// nfs.go —— 本地落盘后端 NasaNfs（对照 Rust oss/nfs.rs / Java NasaNFS）。
//
// 分片数据存 ChunkStore（redis hash，与 Java simpleCache.put(filename, number, bytes) 一致），
// 靠 redis expire(24h) 兜底过期（NFS 不走盘暂存，故无 chunk_conf/延时清理）。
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

// expire24hMs 未 merge 的分片数据保留 24h（对照 Rust EXPIRE_24H_MS）。
const expire24hMs int64 = 1000 * 60 * 60 * 24

// NasaNfs 本地文件落盘上传。对照 Rust NasaNfs。
type NasaNfs struct {
	config OssConfig
	store  ChunkStore
}

// 编译期断言：NasaNfs 实现 UploadFile。
var _ UploadFile = (*NasaNfs)(nil)

// NewNasaNfs 构造（config + 分片缓存）。对照 Rust NasaNfs::new（Java config 来自 ContextUtils，这里显式注入）。
func NewNasaNfs(config OssConfig, store ChunkStore) *NasaNfs {
	return &NasaNfs{config: config, store: store}
}

// nfsMetaFields 元数据 field 名（对照 Java filename + "-chunks" 等，**含 filename 前缀**）。
func nfsMetaFields(filename string) [3]string {
	return [3]string{
		filename + "-chunks",
		filename + "-prefixPath",
		filename + "-postfixPath",
	}
}

// Upload 上传单文件，返回相对路径。对照 Rust NasaNfs::upload。
func (n *NasaNfs) Upload(ctx context.Context, data []byte, filename, prefixPath, postfixPath, prefixName string) (string, error) {
	ext := nfsExt(filename) // **不含点**且小写（无点取整名）
	folder := prefixPath + postfixPath
	if err := os.MkdirAll(folder, 0o755); err != nil {
		return "", ioErr("mkdir %s: %v", folder, err)
	}

	// 文件名去重：原子占名（对照 Java createNewFile + (1)(2)…）。
	// 用 O_CREATE|O_EXCL|O_WRONLY 原子地「创建并独占」——若已存在返回 IsExist，递增 (i) 后缀重试，
	// 从根上避免并发同名覆盖（等价 Rust create_new(true) + AlreadyExists 重试）。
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
	// 循环耗尽（所有 (i) 后缀都被占）→ f 仍为最后一次失败 OpenFile 的 nil；直接 Close 会 nil-deref panic。
	// 守卫返回错误（实务不可达：需同目录同名 2^31-1 个文件）。
	if f == nil {
		return "", ioErr("无法为 %s 分配唯一文件名（去重后缀耗尽）", prefixName)
	}
	_ = f.Close() // 仅占名，下面统一用 WriteFile 写内容（覆盖空占位文件）
	relativePath := postfixPath + "/" + newFilename

	// 图片压缩内联（命中则压缩写盘并 return，对照 Java L63-89）。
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

	// 原始落盘。
	if err := os.WriteFile(fullPath, data, 0o644); err != nil {
		return "", ioErr("write %s: %v", fullPath, err)
	}
	return relativePath, nil
}

// UploadParam 上传（含视频取帧）。对照 Rust NasaNfs::upload_param。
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
	// 视频取帧：落盘后逐帧 ffmpeg 取帧（对照 Rust feature video 分支）。
	videoPath := p.PrefixPath + relative
	for i := range p.VideoFrames {
		if _, err := frameToPic(ctx, videoPath, &p.VideoFrames[i]); err != nil {
			return "", err
		}
	}
	return relative, nil
}

// ChunkUpload 上传一个分片。对照 Rust NasaNfs::chunk_upload。
func (n *NasaNfs) ChunkUpload(ctx context.Context, chunk Chunk) error {
	filename := chunk.Param.Filename
	number := strconv.Itoa(int(chunk.Number))
	// 查重：已传过该序号则跳过（对照 Java containsKey 早返回）。
	if v, err := n.store.HGet(ctx, filename, number); err != nil {
		return err
	} else if v != nil {
		return nil
	}
	meta := nfsMetaFields(filename)
	fnc, fnPre, fnPost := meta[0], meta[1], meta[2]
	// computeIfAbsent：首次写入元数据（非原子，可接受，与 Rust 一致）。
	if v, err := n.store.HGet(ctx, filename, fnc); err != nil {
		return err
	} else if v == nil {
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

// ChunkMerge 合并分片，返回相对路径。对照 Rust NasaNfs::chunk_merge。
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
	chunks, perr := strconv.Atoi(string(cb))
	if perr != nil {
		return "", chunkErr("非法 -chunks")
	}
	numbers, err := n.ChunkUploadedNumbers(ctx, filename)
	if err != nil {
		return "", err
	}
	if len(numbers) == 0 {
		return "", chunkErr("未找到 %s 的切片", filename)
	}
	if len(numbers) < chunks {
		return "", chunkErr("%s 未上传完所有切片", filename)
	}

	readStr := func(field string) (string, error) {
		b, err := n.store.HGet(ctx, filename, field)
		if err != nil {
			return "", err
		}
		return string(b), nil // nil → ""（对照 Rust unwrap_or_default）
	}
	prefixPath, err := readStr(fnPre)
	if err != nil {
		return "", err
	}
	postfixPath, err := readStr(fnPost)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(prefixPath+postfixPath, 0o755); err != nil {
		return "", ioErr("mkdir: %v", err)
	}

	// 合并文件名：ext **含点**（对照 Java substring(lastIndexOf('.'))，与 upload 不含点不对称，保真照搬）。
	ext := ""
	if i := strings.LastIndexByte(filename, '.'); i >= 0 {
		ext = filename[i:]
	}
	relative := fmt.Sprintf("%s/%s%s", postfixPath, random16(), ext)
	mergePath := prefixPath + relative

	mf, err := os.Create(mergePath)
	if err != nil {
		return "", ioErr("create %s: %v", mergePath, err)
	}
	// 按 number 顺序拼接各分片字节。
	for _, num := range numbers {
		b, err := n.store.HGet(ctx, filename, strconv.Itoa(int(num)))
		if err != nil {
			_ = mf.Close()
			return "", err
		}
		if b == nil {
			_ = mf.Close()
			return "", chunkErr("缺分片 %d", num)
		}
		if _, err := mf.Write(b); err != nil {
			_ = mf.Close()
			return "", ioErr("write merge: %v", err)
		}
	}
	if err := mf.Close(); err != nil {
		return "", ioErr("close merge: %v", err)
	}
	if err := n.store.Del(ctx, filename); err != nil {
		return "", err
	}

	// 合并后视频取帧（对照 Rust feature video 分支）。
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

// ChunkUploadedNumbers 已上传的分片号（去元数据键 → int32 → size==1 不排序、否则升序）。
// 对照 Rust NasaNfs::chunk_uploaded_numbers。
func (n *NasaNfs) ChunkUploadedNumbers(ctx context.Context, filename string) ([]int32, error) {
	keys, err := n.store.HKeys(ctx, filename)
	if err != nil {
		return nil, err
	}
	meta := nfsMetaFields(filename)
	return parseChunkNumbers(keys, meta[:]), nil
}

// parseChunkNumbers 过滤掉元数据 field、把剩余 field 名解析成分片号；size!=1 时升序排序。
// 对照 Rust：keys.retain(!meta) + filter_map(parse) + (len!=1 → sort)。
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
		if n, err := strconv.Atoi(k); err == nil { // 非数字 field 忽略（对照 filter_map(parse)）
			nums = append(nums, int32(n))
		}
	}
	// size==1 不排序、否则升序（对照 Java L238）。
	if len(nums) != 1 {
		sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	}
	return nums
}

// containsFold 大小写不敏感判断 list 是否含 target（target 已是小写）。
func containsFold(list []string, target string) bool {
	for _, s := range list {
		if strings.ToLower(s) == target {
			return true
		}
	}
	return false
}
