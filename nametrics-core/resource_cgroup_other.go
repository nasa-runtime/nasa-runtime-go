//go:build !linux

package nametrics_core

// resourceCgroupProbes 业务作用：在无 Linux 控制器的构建中保留固定的来源状态。
// 参数说明: 无。
// 返回：每个 cgroup v2 控制器明确不支持，无宿主资源替代值。
func resourceCgroupProbes(_ ResourceCollectorConfig) []resourceProbe {
	probes := make([]resourceProbe, 0, len(resourceCgroupSources))
	for _, id := range resourceCgroupSources {
		probes = append(probes, resourceProbe{
			id: id,
			read: func(_ *resourceRound) ([]Sample, string) {
				return nil, "unsupported"
			},
		})
	}
	return probes
}
