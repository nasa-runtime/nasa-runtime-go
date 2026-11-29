package naobject

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"

	jsonv2 "github.com/go-json-experiment/json"
)

type chunkConfEntry struct {
	ExpiresAt  int64  `json:"expires_at"`
	Generation string `json:"generation"`
	SHA256     string `json:"sha256"`
}

// MarshalJSON 业务作用：保留旧登记的原期限，新登记同时写入物理代次及正文摘要。
// 参数说明: 无。
// 返回：同一登记记录的 JSON 表达，供原子替换时编码。
func (entry chunkConfEntry) MarshalJSON() ([]byte, error) {
	if entry.Generation == "" {
		return json.Marshal(entry.ExpiresAt)
	}
	type record chunkConfEntry
	return json.Marshal(record(entry))
}

// decodeChunkConfEntry 业务作用：区分旧期限提示与携带文件回收资格的完整登记。
// 参数说明：
// - name：持久登记的分片名称。
// - raw：对应记录的完整 JSON 值。
// 返回：旧期限仍可供核对，新布局缺少任何身份字段或采用无效片名时拒绝。
func decodeChunkConfEntry(name string, raw json.RawMessage) (chunkConfEntry, error) {
	var former int64
	if err := json.Unmarshal(raw, &former); err == nil && former > 0 {
		return chunkConfEntry{ExpiresAt: former}, nil
	}
	var entry chunkConfEntry
	if err := jsonv2.Unmarshal(raw, &entry, jsonv2.RejectUnknownMembers(true)); err != nil ||
		entry.ExpiresAt <= 0 || !validS3DiskChunkName(name) ||
		!validChunkConfDigest(entry.Generation) || !validChunkConfDigest(entry.SHA256) {
		return chunkConfEntry{}, chunkErr("S3 暂存登记缺少有效期限或文件身份")
	}
	return entry, nil
}

// validChunkConfDigest 业务作用：确保持久代次和正文摘要只有一种无路径语义的表示。
// 参数说明：
// - value：登记中的固定长度十六进制值。
// 返回：规范的小写 SHA-256 长度表示时为真。
func validChunkConfDigest(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	raw, err := hex.DecodeString(value)
	return err == nil && hex.EncodeToString(raw) == value
}

const (
	confFile          = "chunk_conf"
	maxChunkConfBytes = 8 << 20
	maxChunkConfParts = 32_768
)

// lockChunkConf 业务作用：串行化同一物理暂存根的登记、分片发布和回收。
// 参数说明：
// - ctx：等待前一个持有者释放的期限。
// - root：实际暂存根，目录自身是锁身份。
// 返回：保有排他权的目录描述符，关闭时释放；无法取得真实锁时拒绝写入。
func lockChunkConf(ctx context.Context, root *os.Root) (*os.File, error) {
	directory, err := root.Open(".")
	if err != nil {
		return nil, ioErr("打开 S3 暂存锁失败: %v", err)
	}
	if err := lockObjectFile(ctx, directory, true); err != nil {
		_ = directory.Close()
		return nil, err
	}
	return directory, nil
}

// chunkConfRead 业务作用：从固定暂存根读取完整过期登记，损坏记录不能被下一次登记覆盖。
// 参数说明：
// - root：宿主持有的物理暂存根。
// 返回：登记文件缺失时返回空表；文件不完整、被替换或超限时返回错误。
func chunkConfRead(root *os.Root) (map[string]chunkConfEntry, error) {
	entries := make(map[string]chunkConfEntry)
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
		if err != nil || !valid || name == "" || entries[name].ExpiresAt != 0 || len(entries) >= maxChunkConfParts {
			return nil, chunkErr("S3 暂存登记键重复、无效或超量")
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return nil, chunkErr("S3 暂存登记记录不完整")
		}
		entry, err := decodeChunkConfEntry(name, raw)
		if err != nil {
			return nil, err
		}
		entries[name] = entry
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
func chunkConfWrite(root *os.Root, entries map[string]chunkConfEntry) error {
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
