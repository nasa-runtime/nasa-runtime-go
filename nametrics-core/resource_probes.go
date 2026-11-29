package nametrics_core

import (
	"maps"
	"slices"
)

type resourceMounts map[uint64]struct{}

// resourceProbes 业务作用：固定当前进程及白名单来源的读取范围和顺序，避免资源误入或同底层对象重复计入。
// 参数说明：
// - config：已验证的资源采样设置。
// 返回：持有固定参数的受限本地读取组合，不实际读取数据。
func resourceProbes(config ResourceCollectorConfig) []resourceProbe {
	var probes []resourceProbe
	maxBytes, maxEntries := config.MaxFileBytes, config.MaxEntries
	if config.Process {
		probes = append(probes,
			resourceProbe{
				id: "process",
				read: func(_ *resourceMounts) ([]Sample, string) {
					return resourceProcessUsage()
				},
			},
			resourceProbe{
				id: "process_memory",
				read: func(_ *resourceMounts) ([]Sample, string) {
					return resourceProcessMemory(maxBytes)
				},
			},
			resourceProbe{
				id: "process_fds",
				read: func(_ *resourceMounts) ([]Sample, string) {
					return resourceProcessFDs(maxEntries)
				},
			},
			resourceProbe{
				id: "process_io",
				read: func(_ *resourceMounts) ([]Sample, string) {
					return resourceProcessIO(maxBytes)
				},
			},
		)
	}
	if config.Cgroup {
		for _, id := range []string{"cgroup_cpu", "cgroup_memory", "cgroup_pids", "cgroup_io", "cgroup_pressure"} {
			probes = append(probes, resourceProbe{
				id:   id,
				read: unsupportedResourceProbe,
			})
		}
	}
	for _, alias := range slices.Sorted(maps.Keys(config.NetworkInterfaces)) {
		device := config.NetworkInterfaces[alias]
		probes = append(probes, resourceProbe{
			id: "network:" + alias,
			read: func(_ *resourceMounts) ([]Sample, string) {
				return resourceNetwork(maxBytes, alias, device)
			},
		})
	}
	for _, alias := range slices.Sorted(maps.Keys(config.Filesystems)) {
		path := config.Filesystems[alias]
		probes = append(probes, resourceProbe{
			id:         "filesystem:" + alias,
			filesystem: true,
			read: func(seen *resourceMounts) ([]Sample, string) {
				return resourceFilesystem(alias, path, *seen)
			},
		})
	}
	return probes
}

// unsupportedResourceProbe 业务作用：让缺少当前采样能力的来源明确报告平台状态。
// 参数说明: 无。
// 返回：不支持状态，不伪造零值资源样本。
func unsupportedResourceProbe(_ *resourceMounts) ([]Sample, string) {
	return nil, "unsupported"
}

// resourceMemorySamples 业务作用：以统一的字节和数量单位交付当前进程内存与线程事实。
// 参数说明：
// - rss：驻留内存真实字节数。
// - virtual：虚拟地址空间真实字节数。
// - threads：当前进程线程数量。
// 返回：只包含三个已校验分项的样本。
func resourceMemorySamples(rss, virtual, threads float64) []Sample {
	return []Sample{
		resourceGauge(resourceMemory, rss, resourceLabel("kind", "rss")...),
		resourceGauge(resourceMemory, virtual, resourceLabel("kind", "virtual")...),
		resourceGauge(resourceThreads, threads),
	}
}
