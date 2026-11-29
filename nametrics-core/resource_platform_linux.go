package nametrics_core

import (
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const (
	resourcePeakRSSUnit = 1024
	resourceFDDirectory = "/proc/self/fd"
)

var errResourceRead = errors.New("nametrics-core: invalid kernel resource text")

// resourceProcessMemory 业务作用：从当前进程的内核状态读取真实字节及线程数量。
// 参数说明：
// - budget：读取完整内核文件的硬上限。
// 返回：三个必须字段及单位均有效时交付，否则整项标为不可用。
func resourceProcessMemory(budget int) ([]Sample, string) {
	text, err := readResourceKernelFile("/proc/self/status", budget)
	if err != nil {
		return nil, "unavailable"
	}
	values := make(map[string]uint64, 3)
	for line := range strings.SplitSeq(text, "\n") {
		key, rest, _ := strings.Cut(line, ":")
		if key != "VmRSS" && key != "VmSize" && key != "Threads" {
			continue
		}
		fields := strings.Fields(rest)
		if key == "Threads" && len(fields) != 1 || key != "Threads" && (len(fields) != 2 || fields[1] != "kB") {
			return nil, "unavailable"
		}
		value, err := resourceUnsigned(fields[0])
		_, duplicate := values[key]
		if err != nil || duplicate {
			return nil, "unavailable"
		}
		values[key] = value
	}
	if len(values) != 3 {
		return nil, "unavailable"
	}
	return resourceMemorySamples(float64(values["VmRSS"])*1024, float64(values["VmSize"])*1024, float64(values["Threads"])), "ready"
}

// resourceProcessIO 业务作用：区分本进程系统调用字节、实际存储字节与读写调用累计数。
// 参数说明：
// - budget：单个内核文件读入的最大字节。
// 返回：全部所需字段有效时交付，读失败或词法错误时不引入零值替代。
func resourceProcessIO(budget int) ([]Sample, string) {
	text, err := readResourceKernelFile("/proc/self/io", budget)
	if err != nil {
		return nil, "unavailable"
	}
	fields, err := resourceKernelFields(text)
	if err != nil {
		return nil, "unavailable"
	}
	var output []Sample
	for _, item := range []struct {
		name, direction, kind string
	}{
		{
			name:      "rchar",
			direction: "read",
			kind:      "syscall",
		},
		{
			name:      "wchar",
			direction: "write",
			kind:      "syscall",
		},
		{
			name:      "read_bytes",
			direction: "read",
			kind:      "storage",
		},
		{
			name:      "write_bytes",
			direction: "write",
			kind:      "storage",
		},
	} {
		value, err := resourceUnsigned(fields[item.name])
		if err != nil {
			return nil, "unavailable"
		}
		output = append(output, resourceCounter(resourceIOBytes, value, resourceLabel("direction", item.direction)[0], resourceLabel("kind", item.kind)[0]))
	}
	for i, name := range []string{"syscr", "syscw"} {
		value, err := resourceUnsigned(fields[name])
		if err != nil {
			return nil, "unavailable"
		}
		output = append(output, resourceCounter(resourceIOCalls, value, resourceLabel("direction", resourceDirections[i])...))
	}
	return output, "ready"
}

// resourceFilesystemBlockSize 业务作用：使用 Linux 文件系统分配块单位，保留旧内核只提供基本块大小时的容量。
// 参数说明：
// - info：当前挂载的系统统计。
// 返回：每个计数块的真实字节数。
func resourceFilesystemBlockSize(info unix.Statfs_t) float64 {
	if info.Frsize > 0 {
		return float64(info.Frsize)
	}
	return float64(info.Bsize)
}

// readResourceKernelFile 业务作用：完整读取固定内核文件，在缓冲和统计表扩展前强制每文件容量。
// 参数说明：
// - path：采样器确定的当前命名空间文件位置。
// - budget：完整 UTF-8 文本的最大字节数。
// 返回：独立内核文本，越界、非法编码或读取失败拒绝；权限错误不合成为不存在。
func readResourceKernelFile(path string, budget int) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	return readResourceText(file, budget)
}

// readResourceText 业务作用：对已打开的内核文件执行统一的完整文本容量约束。
// 参数说明：
// - input：本次已在原命名空间取得的读取权。
// - budget：允许的最大字节数。
// 返回：完整 UTF-8 内容。超长或失败时不返回前缀，文件由调用方关闭。
func readResourceText(input io.Reader, budget int) (string, error) {
	data, err := io.ReadAll(io.LimitReader(input, int64(budget)+1))
	if err != nil || len(data) > budget || !utf8.Valid(data) {
		return "", errResourceRead
	}
	return string(data), nil
}

// resourceUnsigned 业务作用：精确读取内核的非负十进制量，拒绝负值或溢出。
// 参数说明：
// - value：原字段的完整数值词元。
// 返回：非负 uint64 或格式错误，不对缺失值填零。
func resourceUnsigned(value string) (uint64, error) {
	return strconv.ParseUint(strings.TrimPrefix(value, "+"), 10, 64)
}

// resourceKernelFields 业务作用：冻结完整内核键值表，重复键不能覆盖原证据。
// 参数说明：
// - text：已经验证读入边界的 UTF-8 文本。
// 返回：前两词元组成的唯一字段集合，空行或缺少值时拒绝整表。
func resourceKernelFields(text string) (map[string]string, error) {
	values := make(map[string]string)
	if text == "" {
		return values, nil
	}
	for line := range strings.SplitSeq(strings.TrimSuffix(text, "\n"), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return nil, errResourceRead
		}
		key := strings.TrimRight(fields[0], ":")
		if _, duplicate := values[key]; duplicate {
			return nil, errResourceRead
		}
		values[key] = fields[1]
	}
	return values, nil
}
