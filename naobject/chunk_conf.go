// chunk_conf.go —— 分片磁盘暂存的过期配置（对照 Rust oss/chunk_conf.rs / Java AUpload.chunk_conf JSON）。
//
// pfnu(绝对路径) → expireAtMs 的 JSON map，落 {chunkPath}/chunk_conf。
// 用于 S3 磁盘暂存路径的重启重建（init() 读回 → 重新挂 time.AfterFunc 清理）。
package naobject

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
)

const confFile = "chunk_conf"

// chunkConfRead 读全表（不存在/空 → 空 map）。对照 Rust chunk_conf::read。
func chunkConfRead(chunkPath string) map[string]int64 {
	p := filepath.Join(chunkPath, confFile)
	data, err := os.ReadFile(p)
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return map[string]int64{}
	}
	var m map[string]int64
	if err := json.Unmarshal(data, &m); err != nil {
		return map[string]int64{} // 解析失败按空处理（对照 Rust unwrap_or_default）
	}
	return m
}

// chunkConfAdd 加一条（expireAtMs 已是绝对到期时刻 ms）。对照 Rust chunk_conf::add。
func chunkConfAdd(chunkPath, pfnu string, expireAtMs int64) error {
	m := chunkConfRead(chunkPath)
	m[pfnu] = expireAtMs
	return chunkConfWrite(chunkPath, m)
}

// chunkConfRemove 删一条。对照 Rust chunk_conf::remove。
func chunkConfRemove(chunkPath, pfnu string) error {
	m := chunkConfRead(chunkPath)
	if _, ok := m[pfnu]; ok {
		delete(m, pfnu)
		return chunkConfWrite(chunkPath, m)
	}
	return nil
}

func chunkConfWrite(chunkPath string, m map[string]int64) error {
	if err := os.MkdirAll(chunkPath, 0o755); err != nil {
		return ioErr("chunk_conf mkdir: %v", err)
	}
	data, err := json.Marshal(m)
	if err != nil {
		return ioErr("chunk_conf marshal: %v", err)
	}
	if err := os.WriteFile(filepath.Join(chunkPath, confFile), data, 0o644); err != nil {
		return ioErr("chunk_conf write: %v", err)
	}
	return nil
}
