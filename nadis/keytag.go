package nadis

import (
	"bytes"
	"fmt"
	"sync"
)

// keytag.go —— slot 派生：逐字节复刻 Redis 算法（对照 Rust keytag.rs）。
//
// 红线：派生 key 按 slot 计算，不按字符串规则推断——
//   - Redis 有效 hash tag = 第一个 '{' + 其后第一个 '}'，内容非空才生效；
//     空 `{}` → 整 key 哈希，不找后续 tag（实测 slot("foo{}{bar}")=8363 ≠ slot("{bar}")=5061）；
//   - 含括号 key 包一层会被第一个 '}' 截断（slot("{foo{}{bar}}:q")=7673）；
//   - 无生效 tag 的 key 派生辅助 key：用 synthetic tag 表（0..16383 全覆盖，固定算法 v1）。

// Fnv1a64Hex 计算 FNV-1a 64 位稳定摘要，返回 16 位十六进制小写字符串。
// 跨进程/跨版本一致（绝不用随机 seed 的 hasher——那会让持久化 key 成分每进程不同）。
// 用于 operation_id 等需要稳定确定性摘要的场景。对照 Rust fnv1a64_hex。
func Fnv1a64Hex(data []byte) string {
	const offset uint64 = 0xcbf29ce484222325
	const prime uint64 = 0x00000100000001b3
	h := offset
	for _, b := range data {
		h ^= uint64(b)
		h *= prime // Go 的 uint64 乘法天然 wrapping，等价 Rust wrapping_mul
	}
	return fmt.Sprintf("%016x", h)
}

// CRC16 计算 CRC16-XMODEM（Redis CLUSTER KEYSLOT 同款，多项式 0x1021，初值 0）。
// 对照 Rust crc16，逐位复刻。
func CRC16(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// EffectiveTag 提取 Redis 有效 hash tag：第一个 '{' 与其后第一个 '}' 之间非空才生效。
// 返回 nil = 无生效 tag（整 key 参与哈希）。全程按 bytes，不假设 UTF-8。对照 Rust effective_tag。
func EffectiveTag(key []byte) []byte {
	start := bytes.IndexByte(key, '{')
	if start < 0 {
		return nil
	}
	rest := key[start+1:]
	endRel := bytes.IndexByte(rest, '}')
	if endRel < 0 {
		return nil // 无闭括号
	}
	if endRel == 0 {
		return nil // 空 {}：整 key 哈希，不找后续 tag（Redis 规则）
	}
	return rest[:endRel]
}

// RedisSlot 计算 key 的 Cluster slot（0..16383），与 CLUSTER KEYSLOT 一致。对照 Rust redis_slot。
func RedisSlot(key []byte) uint16 {
	hashed := EffectiveTag(key)
	if hashed == nil {
		hashed = key
	}
	return CRC16(hashed) % 16384
}

// synthetic tag 表：slot → 一个保证落在该 slot 的短 tag。
// 固定生成算法 v1：从 0 起遍历计数器，十六进制小写编码为 "t{hex}"，首个命中该 slot 的胜出。
// 表内容由算法唯一决定，跨进程/跨版本稳定。用 sync.Once 懒构建（对照 Rust OnceLock）。
var (
	syntheticTableOnce sync.Once
	syntheticTableData []string
)

func syntheticTable() []string {
	syntheticTableOnce.Do(func() {
		table := make([]string, 16384)
		filled := make([]bool, 16384)
		remaining := 16384
		var counter uint64
		for remaining > 0 {
			tag := fmt.Sprintf("t%x", counter)
			slot := CRC16([]byte(tag)) % 16384
			if !filled[slot] {
				table[slot] = tag
				filled[slot] = true
				remaining--
			}
			counter++
		}
		syntheticTableData = table
	})
	return syntheticTableData
}

// SyntheticTag 取目标 slot 的 synthetic tag（构造期已保证 CRC16(tag)%16384 == slot）。
// 用于 per-key 细粒度同槽派生（预留能力）。对照 Rust synthetic_tag。
func SyntheticTag(slot uint16) string {
	return syntheticTable()[slot%16384]
}

// DeriveSameSlotKey 为 source key 派生同 slot 的辅助 key：`{<tag>}:<suffix>`。
// source 有生效 tag → 复用；无 → 按 RedisSlot(source) 取 synthetic tag。对照 Rust derive_same_slot_key。
func DeriveSameSlotKey(source []byte, suffix string) []byte {
	var tag []byte
	if t := EffectiveTag(source); t != nil {
		tag = t
	} else {
		tag = []byte(SyntheticTag(RedisSlot(source)))
	}
	out := make([]byte, 0, len(tag)+len(suffix)+3)
	out = append(out, '{')
	out = append(out, tag...)
	out = append(out, '}', ':')
	out = append(out, suffix...)
	return out
}
