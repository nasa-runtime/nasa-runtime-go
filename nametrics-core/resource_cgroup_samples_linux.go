package nametrics_core

import (
	"os"
	"strings"
)

// readCgroupCPU 业务作用：读取本级累计 CPU、调度周期和可用的有限配额，不把本级限制解释为祖先有效上限。
// 参数说明：
// - root：本轮已确认的当前组目录。
// - budget：每个统计文件的完整文本上限。
// 返回：各真实可用的 CPU 分项，未提供控制器时不支持，无限配额省略限制指标。
func readCgroupCPU(root *os.Root, budget int) ([]Sample, error) {
	fields, err := cgroupStatMap(root, "cpu.stat", budget)
	if err != nil {
		return nil, err
	}
	var output []Sample
	for i, key := range []string{"usage_usec", "user_usec", "system_usec"} {
		if value, found := fields[key]; found {
			number, err := resourceUnsigned(value)
			if err != nil {
				return nil, err
			}
			mode := []string{"total", "user", "system"}[i]
			output = append(output, resourceCounter(resourceCgroupCPUTime, number, resourceLabel("mode", mode)...))
		}
	}
	if len(output) == 0 {
		return nil, errCgroupUnsupported
	}
	for i, key := range []string{"nr_periods", "nr_throttled"} {
		if value, found := fields[key]; found {
			number, err := resourceUnsigned(value)
			if err != nil {
				return nil, err
			}
			output = append(output, resourceCounter(resourceCgroupPeriods, number, resourceLabel("kind", []string{"total", "throttled"}[i])...))
		}
	}
	if value, found := fields["throttled_usec"]; found {
		number, err := resourceUnsigned(value)
		if err != nil {
			return nil, err
		}
		output = append(output, resourceCounter(resourceCgroupThrottled, number))
	}
	text, exists, err := cgroupKernelFile(root, "cpu.max", budget)
	if err != nil {
		return nil, err
	}
	if !exists {
		return output, nil
	}
	parts := strings.Fields(text)
	if len(parts) != 2 {
		return nil, errResourceRead
	}
	if parts[0] != "max" {
		quota, quotaErr := resourceUnsigned(parts[0])
		period, periodErr := resourceUnsigned(parts[1])
		if quotaErr != nil || periodErr != nil || period == 0 {
			return nil, errResourceRead
		}
		output = append(output, resourceGauge(resourceCgroupCores, float64(quota)/float64(period)))
	}
	return output, nil
}

// readCgroupMemory 业务作用：保留本组当前占用、分项、有限上限和原内核的压力与 OOM 次数。
// 参数说明：
// - root：本轮已确认的当前组目录。
// - budget：每个统计文件的完整文本上限。
// 返回：内存控制器确切的可用事实，缺少必需当前量时不支持，分项不相加替代当前占用。
func readCgroupMemory(root *os.Root, budget int) ([]Sample, error) {
	output, err := cgroupCurrentAndLimits(root, budget, resourceCgroupMemBytes, "memory.current",
		[]string{"memory.max", "memory.swap.current", "memory.swap.max"}, []string{"limit", "swap", "swap_limit"})
	if err != nil {
		return nil, err
	}
	fields, err := cgroupStatMap(root, "memory.stat", budget)
	if err != nil {
		return nil, err
	}
	for _, key := range resourceCgroupMemoryKinds {
		if value, found := fields[key]; found {
			number, err := resourceUnsigned(value)
			if err != nil {
				return nil, err
			}
			output = append(output, resourceGauge(resourceCgroupMemBytes, float64(number), resourceLabel("kind", key)...))
		}
	}
	events, err := cgroupStatMap(root, "memory.events", budget)
	if err != nil {
		return nil, err
	}
	for _, key := range resourceCgroupMemoryEvents {
		if value, found := events[key]; found {
			number, err := resourceUnsigned(value)
			if err != nil {
				return nil, err
			}
			output = append(output, resourceCounter(resourceCgroupMemEvents, number, resourceLabel("kind", key)...))
		}
	}
	return output, nil
}

// readCgroupPIDs 业务作用：取得当前组的真实进程线程数量与有限上限。
// 参数说明：
// - root：本轮已确认的当前组目录。
// - budget：单文件的字节上限。
// 返回：当前量和实际有限限制。缺失控制器时不支持，max 不发布零或无限值假象。
func readCgroupPIDs(root *os.Root, budget int) ([]Sample, error) {
	return cgroupCurrentAndLimits(root, budget, resourceCgroupProcesses, "pids.current", []string{"pids.max"}, []string{"limit"})
}

// cgroupCurrentAndLimits 业务作用：用同一规则读取必需当前量和独立可选有限分项。
// 参数说明：
// - root：已确认的当前组目录。
// - budget：每个文本的硬容量。
// - family：固定输出族。
// - current：必须存在且能解析为整数的当前量文件名。
// - optional：允许缺席或标明 max 的其它固定文件。
// - kinds：对应各可选文件的公开有限维度。
// 返回：当前量与有效分项。文件缺席语义、无限和读取失败保持可区分。
func cgroupCurrentAndLimits(root *os.Root, budget int, family, current string, optional, kinds []string) ([]Sample, error) {
	text, exists, err := cgroupKernelFile(root, current, budget)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, errCgroupUnsupported
	}
	value, err := resourceUnsigned(strings.TrimSpace(text))
	if err != nil {
		return nil, err
	}
	output := []Sample{resourceGauge(family, float64(value), resourceLabel("kind", "current")...)}
	for i, filename := range optional {
		text, exists, err := cgroupKernelFile(root, filename, budget)
		if err != nil {
			return nil, err
		}
		text = strings.TrimSpace(text)
		if !exists || text == "max" {
			continue
		}
		value, err := resourceUnsigned(text)
		if err != nil {
			return nil, err
		}
		output = append(output, resourceGauge(family, float64(value), resourceLabel("kind", kinds[i])...))
	}
	return output, nil
}

// cgroupStatMap 业务作用：完整读取控制器的固定键值文件，保持可忽略缺席与格式损坏的区别。
// 参数说明：
// - root：原组的已确认目录。
// - name：固定内核文件名。
// - budget：允许读取的完整字节。
// 返回：已审计表，缺席返回空，重复或损坏拒绝。
func cgroupStatMap(root *os.Root, name string, budget int) (map[string]string, error) {
	text, exists, err := cgroupKernelFile(root, name, budget)
	if err != nil || !exists {
		return nil, err
	}
	return resourceKernelFields(text)
}

// readCgroupIO 业务作用：只按明确选中的设备号发布本组存储累计量，内核发现其它设备时忽略。
// 参数说明：
// - root：本轮已确认的当前组目录。
// - budget：I/O 控制器文件完整字节限制。
// - aliases：设备精确号到公开标签的有限映射。
// 返回：所选设备实际出现的累计字节和操作数，缺席时省略，不将设备总量作为当前组证据。
func readCgroupIO(root *os.Root, budget int, aliases map[string]string) ([]Sample, error) {
	if len(aliases) == 0 {
		return nil, errCgroupUnsupported
	}
	text, exists, err := cgroupKernelFile(root, "io.stat", budget)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, errCgroupUnsupported
	}
	if text == "" {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(aliases))
	var output []Sample
	for line := range strings.SplitSeq(strings.TrimSuffix(text, "\n"), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			return nil, errResourceRead
		}
		device := fields[0]
		alias, allowed := aliases[device]
		if !allowed {
			continue
		}
		if _, duplicate := seen[device]; duplicate {
			return nil, errResourceRead
		}
		seen[device] = struct{}{}
		values := make(map[string]string, len(fields)-1)
		for _, field := range fields[1:] {
			key, value, found := strings.Cut(field, "=")
			_, duplicate := values[key]
			if !found || duplicate {
				return nil, errResourceRead
			}
			values[key] = value
		}
		deviceLabel := resourceLabel("device", alias)[0]
		for i, key := range []string{"rbytes", "wbytes", "dbytes", "rios", "wios", "dios"} {
			if value, found := values[key]; found {
				number, err := resourceUnsigned(value)
				if err != nil {
					return nil, err
				}
				family := resourceCgroupIOBytes
				if i >= len(resourceCgroupIOTypes) {
					family = resourceCgroupIOOps
				}
				direction := resourceCgroupIOTypes[i%len(resourceCgroupIOTypes)]
				output = append(output, resourceCounter(family, number, deviceLabel, resourceLabel("direction", direction)[0]))
			}
		}
	}
	return output, nil
}

// readCgroupPressure 业务作用：交付实际存在的 CPU、内存及 I/O 累计等待时间，不将短窗口均值写成累计指标。
// 参数说明：
// - root：原 cgroup 目录读取权。
// - budget：每个内核文件的文本上限。
// 返回：实际 some/full 累计微秒；无控制器时不支持，重复状态或非法累计字段拒绝本来源。
func readCgroupPressure(root *os.Root, budget int) ([]Sample, error) {
	var output []Sample
	for _, resource := range resourcePressureResources {
		text, exists, err := cgroupKernelFile(root, resource+".pressure", budget)
		if err != nil {
			return nil, err
		}
		if !exists || text == "" {
			continue
		}
		seen := make(map[string]struct{}, len(resourcePressureKinds))
		for line := range strings.SplitSeq(strings.TrimSuffix(text, "\n"), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 0 {
				return nil, errResourceRead
			}
			kind := fields[0]
			if kind != "some" && kind != "full" {
				continue
			}
			if _, duplicate := seen[kind]; duplicate {
				return nil, errResourceRead
			}
			seen[kind] = struct{}{}
			var total string
			for _, part := range fields[1:] {
				if value, found := strings.CutPrefix(part, "total="); found {
					total = value
					break
				}
			}
			value, err := resourceUnsigned(total)
			if err != nil {
				return nil, err
			}
			output = append(output, resourceCounter(resourceCgroupPressureDuration, value, resourceLabel("resource", resource)[0], resourceLabel("kind", kind)[0]))
		}
	}
	if len(output) == 0 {
		return nil, errCgroupUnsupported
	}
	return output, nil
}
