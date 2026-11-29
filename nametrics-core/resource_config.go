package nametrics_core

import (
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// ErrResourceCollectorConfig 表示采样预算或固定来源声明超出资源合同。
var ErrResourceCollectorConfig = errors.New("nametrics-core: invalid resource collector configuration")

// ResourceCollectorConfig 限定当前进程及预先声明的文件系统、网卡和 cgroup 采样范围。
type ResourceCollectorConfig struct {
	Enabled            bool
	Interval           time.Duration
	FilesystemInterval time.Duration
	Timeout            time.Duration
	StaleAfter         time.Duration
	Process            bool
	Cgroup             bool
	Filesystems        map[string]string
	NetworkInterfaces  map[string]string
	IODevices          map[string]string
	MaxFileBytes       int
	MaxEntries         int
}

// DefaultResourceCollectorConfig 业务作用：在显式启用后提供有限周期和默认当前进程范围。
// 参数说明: 无。
// 返回：停用设置、5秒采样、1秒超时、15秒新鲜度及空外部白名单。
func DefaultResourceCollectorConfig() ResourceCollectorConfig {
	return ResourceCollectorConfig{
		Interval:           5 * time.Second,
		FilesystemInterval: 30 * time.Second,
		Timeout:            time.Second,
		StaleAfter:         15 * time.Second,
		Process:            true,
		Cgroup:             true,
		MaxFileBytes:       65536,
		MaxEntries:         65536,
	}
}

// Validate 业务作用：在访问任何系统资源前约束周期、文件容量和对外标签的白名单身份。
// 参数说明: 无。
// 返回：设置均在有限范围且来源唯一时成功，即使停用也拒绝非法声明，不访问路径或内核。
func (c ResourceCollectorConfig) Validate() error {
	if c.Interval < time.Second || c.Interval > 300*time.Second ||
		c.FilesystemInterval < c.Interval || c.FilesystemInterval > 300*time.Second ||
		c.Timeout < 100*time.Millisecond || c.Timeout > 30*time.Second || c.Timeout > c.Interval ||
		c.StaleAfter < 2*c.Interval || c.StaleAfter > 900*time.Second ||
		c.MaxFileBytes < 4096 || c.MaxFileBytes > 1048576 || c.MaxEntries < 256 || c.MaxEntries > 1000000 {
		return ErrResourceCollectorConfig
	}
	if !validResourceSources(c.Filesystems, validResourceMount) ||
		!validResourceSources(c.NetworkInterfaces, validResourceNetwork) ||
		!validResourceSources(c.IODevices, validResourceDevice) {
		return ErrResourceCollectorConfig
	}
	return nil
}

// validResourceSources 业务作用：拒绝会扩大指标目录或用多个别名重复声明同一资源的映射。
// 参数说明：
// - values：某一类固定别名到原资源值的映射。
// - validTarget：对应资源的纯语法校验。
// 返回：每类最多16个合法、唯一的来源，未知或重复项整组拒绝。
func validResourceSources(values map[string]string, validTarget func(string) bool) bool {
	if len(values) > 16 {
		return false
	}
	seen := make(map[string]struct{}, len(values))
	for alias, target := range values {
		if !validResourceText(alias, 48, "_-") || !validTarget(target) {
			return false
		}
		if _, duplicate := seen[target]; duplicate {
			return false
		}
		seen[target] = struct{}{}
	}
	return true
}

// validResourceText 业务作用：限制公开别名和接口名的字节语法，防止不同输入被编码为相同标识。
// 参数说明：
// - value：候选原文。
// - maximum：最大允许字节数。
// - extra：固定 ASCII 字母数字之外的允许符号。
// 返回：非空且只包含允许字符时成功。
func validResourceText(value string, maximum int, extra string) bool {
	if len(value) == 0 || len(value) > maximum {
		return false
	}
	for _, char := range value {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || strings.ContainsRune(extra, char) {
			continue
		}
		return false
	}
	return true
}

// validResourceMount 业务作用：约束白名单文件系统路径，避免通过相对路径或父级跳转改变授权范围。
// 参数说明：
// - value：候选 Unix 绝对路径。
// 返回：路径长度及语法允许时成功，不解析链接或检查路径是否实际存在。
func validResourceMount(value string) bool {
	if !strings.HasPrefix(value, "/") || len(value) > 4096 || strings.ContainsFunc(value, unicode.IsControl) {
		return false
	}
	for part := range strings.SplitSeq(value, "/") {
		if part == ".." {
			return false
		}
	}
	return true
}

// validResourceNetwork 业务作用：限制白名单网卡名，禁止通过路径片段跳转到非接口资源。
// 参数说明：
// - value：当前网络命名空间的候选接口名。
// 返回：最多64个 ASCII 合法字节且无分隔路径字符时成功。
func validResourceNetwork(value string) bool {
	return validResourceText(value, 64, "_.-")
}

// validResourceDevice 业务作用：只接受固定的 cgroup I/O 设备主次号声明。
// 参数说明：
// - value：以冒号分隔的候选无符号设备号。
// 返回：主号和次号都能以十进制 uint32 表示时成功，不查询设备或文件系统。
func validResourceDevice(value string) bool {
	major, minor, found := strings.Cut(value, ":")
	if !found {
		return false
	}
	_, majorErr := strconv.ParseUint(strings.TrimPrefix(major, "+"), 10, 32)
	_, minorErr := strconv.ParseUint(strings.TrimPrefix(minor, "+"), 10, 32)
	return majorErr == nil && minorErr == nil
}
