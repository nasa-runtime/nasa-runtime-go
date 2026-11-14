package natxsqlite

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
)

var ErrCacheNamespaceUnavailable = errors.New("natx-sqlite: cache namespace unavailable")

// newCacheNamespace 业务作用：为每个来源owner冻结独立随机缓存命名空间，避免进程重启或owner重建时复用旧共享缓存。
// 参数说明: 无。
// 返回：32字节系统随机材料的固定ASCII命名空间；材料不足只交付不可用，不退回PID、时刻、路径或进程内编号。
func newCacheNamespace() (string, bool) {
	var nonce [32]byte
	reader := rand.Reader
	if _, err := io.ReadFull(reader, nonce[:]); err != nil {
		return "", false
	}
	return "sqlite-" + hex.EncodeToString(nonce[:]), true
}

// CacheNamespace 业务作用：读取原owner在启动时冻结的缓存隔离名称，不把历史名称授予来源或缓存交付资格。
// 参数说明: 无。
// 返回：同owner持续稳定、关闭后仍可读取的历史名称；零来源或启动随机材料不足时固定拒绝，不执行IO或补造身份。
func (s *DataSource) CacheNamespace() (string, error) {
	if s == nil || s.state == nil || s.state.cache == nil || s.state.cache.namespace == "" {
		return "", ErrCacheNamespaceUnavailable
	}
	return s.state.cache.namespace, nil
}
