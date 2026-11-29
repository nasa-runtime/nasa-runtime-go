package naobject

import (
	"encoding/json"
	"errors"
	"io"
	"os"
)

const (
	confFile          = "chunk_conf"
	maxChunkConfBytes = 8 << 20
	maxChunkConfParts = 32_768
)

// chunkConfRead 业务作用：从固定暂存根读取完整过期登记，损坏记录不能被下一次登记覆盖。
// 参数说明：
// - root：宿主持有的物理暂存根。
// 返回：登记文件缺失时返回空表；文件不完整、被替换或超限时返回错误。
func chunkConfRead(root *os.Root) (map[string]int64, error) {
	entries := make(map[string]int64)
	before, err := root.Lstat(confFile)
	if errors.Is(err, os.ErrNotExist) {
		return entries, nil
	}
	if err != nil || !before.Mode().IsRegular() || before.Size() > maxChunkConfBytes {
		return nil, ioErr("S3 暂存登记必须是未超限的普通文件")
	}
	file, err := root.Open(confFile)
	if err != nil {
		return nil, ioErr("打开 S3 暂存登记失败: %v", err)
	}
	defer file.Close()
	after, err := file.Stat()
	if err != nil || !os.SameFile(before, after) {
		return nil, ioErr("S3 暂存登记身份已改变")
	}
	reader := &io.LimitedReader{
		R: file,
		N: maxChunkConfBytes + 1,
	}
	decoder := json.NewDecoder(reader)
	if start, err := decoder.Token(); err != nil || start != json.Delim('{') {
		return nil, chunkErr("S3 暂存登记必须为完整 JSON 对象")
	}
	for decoder.More() {
		key, err := decoder.Token()
		name, valid := key.(string)
		if err != nil || !valid || name == "" || entries[name] != 0 || len(entries) >= maxChunkConfParts {
			return nil, chunkErr("S3 暂存登记键重复、无效或超量")
		}
		var deadline int64
		if err := decoder.Decode(&deadline); err != nil || deadline <= 0 {
			return nil, chunkErr("S3 暂存登记期限无效")
		}
		entries[name] = deadline
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') {
		return nil, chunkErr("S3 暂存登记缺少结束标记")
	}
	if _, err := decoder.Token(); err != io.EOF || reader.N == 0 {
		return nil, chunkErr("S3 暂存登记有多余数据或超过容量")
	}
	return entries, nil
}

// chunkConfWrite 业务作用：在原根目录的独占锁下持久替换完整过期登记。
// 参数说明：
// - root：当前持有独占锁的物理暂存根。
// - entries：同一物理登记读取并应用完整变更后的记录。
// 返回：文件内容和目录均同步后确认；替换后的同步失败保留当前文件供重查。
func chunkConfWrite(root *os.Root, entries map[string]int64) error {
	if len(entries) > maxChunkConfParts {
		return chunkErr("S3 暂存登记片数达到上限")
	}
	data, err := json.Marshal(entries)
	if err != nil || len(data) > maxChunkConfBytes {
		return chunkErr("S3 暂存登记编码失败或超过容量")
	}
	token, err := newNFSChunkToken()
	if err != nil {
		return err
	}
	stage := ".nasa-s3-conf-" + token
	file, err := root.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return ioErr("创建 S3 私有登记失败: %v", err)
	}
	defer root.Remove(stage)
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return ioErr("写入 S3 暂存登记失败: %v", err)
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return ioErr("同步 S3 暂存登记失败: %v", err)
	}
	// 原子替换前已同步完整内容，独立进程只能观察原登记或新登记。
	if err := root.Rename(stage, confFile); err != nil {
		return ioErr("发布 S3 暂存登记失败: %v", err)
	}
	return syncNFSChunkDirectory(root, ".")
}
