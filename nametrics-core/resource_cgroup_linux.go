package nametrics_core

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"
)

var errCgroupUnsupported = errors.New("nametrics-core: cgroup controller is unavailable on this kernel")

// resourceCgroupProbes 业务作用：冻结五个控制器的读取合同和设备别名，整个轮次共享同一原 cgroup 目录。
// 参数说明：
// - config：完整读取预算和已验证设备白名单。
// 返回：有界控制器读取者，不进行内核访问。只接受精确设备号的统计。
func resourceCgroupProbes(config ResourceCollectorConfig) []resourceProbe {
	budget := config.MaxFileBytes
	aliases := make(map[string]string, len(config.IODevices))
	for alias, device := range config.IODevices {
		aliases[device] = alias
	}
	readers := []func(*os.Root, int) ([]Sample, error){
		readCgroupCPU,
		readCgroupMemory,
		readCgroupPIDs,
		func(root *os.Root, limit int) ([]Sample, error) {
			return readCgroupIO(root, limit, aliases)
		},
		readCgroupPressure,
	}
	probes := make([]resourceProbe, 0, len(readers))
	for i, reader := range readers {
		probes = append(probes, resourceProbe{
			id: resourceCgroupSources[i],
			read: func(round *resourceRound) ([]Sample, string) {
				if round.cgroupStatus == "" {
					round.cgroup, round.cgroupStatus = openResourceCgroup(budget)
				}
				if round.cgroup == nil {
					return nil, round.cgroupStatus
				}
				samples, err := reader(round.cgroup, budget)
				if err != nil {
					if errors.Is(err, errCgroupUnsupported) {
						return nil, "unsupported"
					}
					return nil, "unavailable"
				}
				return samples, "ready"
			},
		})
	}
	return probes
}

// openResourceCgroup 业务作用：在每轮仅定位当前进程可见的统一 cgroup，保留同一目录的有界打开权。
// 参数说明：
// - budget：两个定位文件单独适用的字节上限。
// 返回：原目录与 ready；不存在统一层级时 unsupported，布局模糊、权限或读取失败时 unavailable。
func openResourceCgroup(budget int) (*os.Root, string) {
	membership, err := readResourceKernelFile("/proc/self/cgroup", budget)
	if err != nil {
		return nil, "unavailable"
	}
	group, err := cgroupMembership(membership)
	if err != nil {
		if errors.Is(err, errCgroupUnsupported) {
			return nil, "unsupported"
		}
		return nil, "unavailable"
	}
	mounts, err := readResourceKernelFile("/proc/self/mountinfo", budget)
	if err != nil {
		return nil, "unavailable"
	}
	path, err := cgroupMountDirectory(group, mounts)
	if err != nil {
		return nil, "unavailable"
	}
	// 所有控制器以独占 Root 读取固定相对文件，禁止通过统计路径跳出已确认的目录。
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, "unavailable"
	}
	return root, "ready"
}

// cgroupMembership 业务作用：取当前进程唯一统一层级中的成员路径，拒绝不明确的组归属。
// 参数说明：
// - text：本进程真实成员记录。
// 返回：经校验的绝对组路径；旧布局为不支持，重复或不合法路径不可用。
func cgroupMembership(text string) (string, error) {
	var group string
	for line := range strings.SplitSeq(text, "\n") {
		value, unified := strings.CutPrefix(line, "0::")
		if !unified {
			continue
		}
		if group != "" {
			return "", errResourceRead
		}
		var err error
		group, err = decodeCgroupPath(value)
		if err != nil {
			return "", err
		}
	}
	if group == "" {
		return "", errCgroupUnsupported
	}
	return group, nil
}

// decodeCgroupPath 业务作用：恢复内核八进制路径转义并复验绝对路径边界，阻止父级跳转。
// 参数说明：
// - value：原 membership 或 mountinfo 路径列。
// 返回：独立完整路径，转义、编码或根边界非法时拒绝。
func decodeCgroupPath(value string) (string, error) {
	var decoded strings.Builder
	for index := 0; index < len(value); index++ {
		if value[index] != '\\' {
			decoded.WriteByte(value[index])
			continue
		}
		if index+3 >= len(value) {
			return "", errResourceRead
		}
		digits := value[index+1 : index+4]
		if digits[0] < '0' || digits[0] > '3' || digits[1] < '0' || digits[1] > '7' || digits[2] < '0' || digits[2] > '7' {
			return "", errResourceRead
		}
		n, _ := strconv.ParseUint(digits, 8, 8)
		decoded.WriteByte(byte(n))
		index += 3
	}
	path := decoded.String()
	if !utf8.ValidString(path) || !validResourceMount(path) {
		return "", errResourceRead
	}
	return filepath.Clean(path), nil
}

// cgroupMountDirectory 业务作用：从当前统一层级选择仍处于同一挂载根下的唯一真实目录。
// 参数说明：
// - group：已验证的当前进程成员绝对路径。
// - text：当前 mountinfo 的完整内容。
// 返回：唯一真实目录。未匹配、多个独立目标或挂载逃逸时拒绝，不回退到宿主机根统计。
func cgroupMountDirectory(group, text string) (string, error) {
	var selected string
	for line := range strings.SplitSeq(strings.TrimSuffix(text, "\n"), "\n") {
		left, right, valid := strings.Cut(line, " - ")
		if !valid {
			return "", errResourceRead
		}
		filesystem := strings.Fields(right)
		if len(filesystem) == 0 || filesystem[0] != "cgroup2" {
			continue
		}
		fields := strings.Fields(left)
		if len(fields) < 6 {
			return "", errResourceRead
		}
		root, err := decodeCgroupPath(fields[3])
		if err != nil {
			return "", err
		}
		mounted, err := decodeCgroupPath(fields[4])
		if err != nil {
			return "", err
		}
		relative, err := filepath.Rel(root, group)
		if err != nil || relative == ".." || strings.HasPrefix(relative, "../") {
			continue
		}
		actual, err := filepath.EvalSymlinks(filepath.Join(mounted, relative))
		if err != nil {
			return "", err
		}
		mount, err := filepath.EvalSymlinks(mounted)
		if err != nil {
			return "", err
		}
		// 成员的真实目录仍须在挂载边界内，路径相似前缀不能跨到其它资源。
		verified, err := filepath.Rel(mount, actual)
		if err != nil || verified == ".." || strings.HasPrefix(verified, "../") || selected != "" && selected != actual {
			return "", errResourceRead
		}
		selected = actual
	}
	if selected == "" {
		return "", errResourceRead
	}
	return selected, nil
}

// cgroupKernelFile 业务作用：读取当前组的固定控制器文件并区分内核缺项与权限或内容失败。
// 参数说明：
// - root：本轮已经确认的原组打开权。
// - name：控制器定义的固定相对文件名。
// - budget：单文件硬容量。
// 返回：完整内核文本、是否存在及错误。确切缺失交付 false，其它失败不降为可忽略缺席。
func cgroupKernelFile(root *os.Root, name string, budget int) (string, bool, error) {
	file, err := root.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	defer file.Close()
	text, err := readResourceText(file, budget)
	return text, true, err
}
