//go:build linux || darwin

package nametrics_core

import (
	"io"
	"math"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// resourceProcessUsage 业务作用：取得当前进程真实累计 CPU 时间、缺页数、切换数和峰值驻留字节。
// 参数说明: 无。
// 返回：系统读成功后的独立分项；非法或不可读取的结果标为不可用。
func resourceProcessUsage() ([]Sample, string) {
	var usage unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &usage); err != nil || usage.Utime.Sec < 0 || usage.Utime.Usec < 0 ||
		usage.Stime.Sec < 0 || usage.Stime.Usec < 0 || usage.Minflt < 0 || usage.Majflt < 0 ||
		usage.Nvcsw < 0 || usage.Nivcsw < 0 || usage.Maxrss < 0 {
		return nil, "unavailable"
	}
	return []Sample{
		resourceCounter(resourceCPU, resourceMicros(usage.Utime), resourceLabel("mode", "user")...),
		resourceCounter(resourceCPU, resourceMicros(usage.Stime), resourceLabel("mode", "system")...),
		resourceCounter(resourceFaults, uint64(usage.Minflt), resourceLabel("kind", "minor")...),
		resourceCounter(resourceFaults, uint64(usage.Majflt), resourceLabel("kind", "major")...),
		resourceCounter(resourceSwitches, uint64(usage.Nvcsw), resourceLabel("kind", "voluntary")...),
		resourceCounter(resourceSwitches, uint64(usage.Nivcsw), resourceLabel("kind", "involuntary")...),
		resourceGauge(resourceMemory, float64(usage.Maxrss)*resourcePeakRSSUnit, resourceLabel("kind", "peak_rss")...),
	}, "ready"
}

// resourceMicros 业务作用：将非负系统计时按累计微秒发布，保持极大数值不回绕。
// 参数说明：
// - value：已经验证非负的当前进程 timeval。
// 返回：可以精确表示时交付累计微秒，超过 uint64 时饱和。
func resourceMicros(value unix.Timeval) uint64 {
	seconds, micros := uint64(value.Sec), uint64(value.Usec)
	if seconds > (math.MaxUint64-micros)/1_000_000 {
		return math.MaxUint64
	}
	return seconds*1_000_000 + micros
}

// resourceProcessFDs 业务作用：有界枚举当前打开描述符并保留有限软上限，避免把采集自身占用计进观察值。
// 参数说明：
// - budget：枚举条目硬限，超出后不交付截断数量。
// 返回：当前打开数及可用软上限；失败只报告采样不可用。
func resourceProcessFDs(budget int) ([]Sample, string) {
	directory, err := os.Open(resourceFDDirectory)
	if err != nil {
		return nil, "unavailable"
	}
	defer directory.Close()
	var count int
	for {
		names, err := directory.Readdirnames(min(64, budget-count+1))
		count += len(names)
		if count > budget || err != nil && err != io.EOF {
			return nil, "unavailable"
		}
		if err == io.EOF {
			break
		}
	}
	// 采集目录自身占有一个描述符，避免多报告这一次观察带来的占用。
	output := []Sample{resourceGauge(resourceFDs, float64(max(count-1, 0)), resourceLabel("kind", "open")...)}
	var limit unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err == nil && limit.Cur != unix.RLIM_INFINITY {
		output = append(output, resourceGauge(resourceFDs, float64(limit.Cur), resourceLabel("kind", "soft_limit")...))
	}
	return output, "ready"
}

// resourceFilesystem 业务作用：取得白名单路径实际挂载的容量及读写状态，同一设备只归最先匹配的固定别名。
// 参数说明：
// - alias：公开指标使用的固定挂载别名。
// - path：预先验证的绝对路径，只读取元数据。
// - seen：本轮已成功采集的设备集合。
// 返回：实际字节、inode 与只读状态；设备重复单独报告，未建立成功容量时不占用设备名额。
func resourceFilesystem(alias, path string, seen resourceMounts) ([]Sample, string) {
	metadata, err := os.Stat(path)
	if err != nil {
		return nil, "unavailable"
	}
	stat, ok := metadata.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, "unavailable"
	}
	device := uint64(stat.Dev)
	if _, duplicate := seen[device]; duplicate {
		return nil, "duplicate"
	}
	var info unix.Statfs_t
	if err := unix.Statfs(path, &info); err != nil {
		return nil, "unavailable"
	}
	blockSize := resourceFilesystemBlockSize(info)
	if blockSize <= 0 {
		return nil, "unavailable"
	}
	seen[device] = struct{}{}
	readonly := float64(0)
	if info.Flags&1 != 0 {
		readonly = 1
	}
	mount := resourceLabel("mount", alias)[0]
	size := resourceLabel("kind", "size")[0]
	free := resourceLabel("kind", "free")[0]
	available := resourceLabel("kind", "available")[0]
	return []Sample{
		resourceGauge(resourceFSBytes, float64(info.Blocks)*blockSize, mount, size),
		resourceGauge(resourceFSBytes, float64(info.Bfree)*blockSize, mount, free),
		resourceGauge(resourceFSBytes, float64(info.Bavail)*blockSize, mount, available),
		resourceGauge(resourceFSInodes, float64(info.Files), mount, size),
		resourceGauge(resourceFSInodes, float64(info.Ffree), mount, free),
		resourceGauge(resourceFSInodes, float64(info.Ffree), mount, available),
		resourceGauge(resourceFSReadonly, readonly, mount),
	}, "ready"
}
