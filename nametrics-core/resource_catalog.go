package nametrics_core

import (
	"maps"
	"slices"
)

const (
	resourceCPU                    = "napp_process_cpu_microseconds_total"
	resourceMemory                 = "napp_process_memory_bytes"
	resourceThreads                = "napp_process_threads"
	resourceFDs                    = "napp_process_fds"
	resourceFaults                 = "napp_process_page_faults_total"
	resourceSwitches               = "napp_process_context_switches_total"
	resourceIOBytes                = "napp_process_io_bytes_total"
	resourceIOCalls                = "napp_process_io_operations_total"
	resourceCgroupCPUTime          = "napp_cgroup_cpu_microseconds_total"
	resourceCgroupThrottled        = "napp_cgroup_cpu_throttled_microseconds_total"
	resourceCgroupPeriods          = "napp_cgroup_cpu_periods_total"
	resourceCgroupCores            = "napp_cgroup_cpu_limit_cores"
	resourceCgroupMemBytes         = "napp_cgroup_memory_bytes"
	resourceCgroupMemEvents        = "napp_cgroup_memory_events_total"
	resourceCgroupProcesses        = "napp_cgroup_pids"
	resourceCgroupIOBytes          = "napp_cgroup_io_bytes_total"
	resourceCgroupIOOps            = "napp_cgroup_io_operations_total"
	resourceCgroupPressureDuration = "napp_cgroup_pressure_microseconds_total"
	resourceFSBytes                = "napp_filesystem_bytes"
	resourceFSInodes               = "napp_filesystem_inodes"
	resourceFSReadonly             = "napp_filesystem_read_only"
	resourceNetBytes               = "napp_network_bytes_total"
	resourceNetPackets             = "napp_network_packets_total"
	resourceNetErrors              = "napp_network_errors_total"
	resourceNetDropped             = "napp_network_dropped_total"
	resourceAvailable              = "napp_resource_collection_available"
	resourceState                  = "napp_resource_collection_state"
	resourceErrors                 = "napp_resource_collection_errors_total"
	resourceLastSuccess            = "napp_resource_collection_last_success_timestamp_seconds"
	resourceDuration               = "napp_resource_collection_duration_seconds"
)

var (
	resourceStates             = []string{"uninitialized", "unsupported", "unavailable", "stale", "ready", "duplicate"}
	resourceDurations          = []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 30}
	resourceDirections         = []string{"read", "write"}
	resourceNetDirections      = []string{"receive", "transmit"}
	resourceCgroupSources      = []string{"cgroup_cpu", "cgroup_memory", "cgroup_pids", "cgroup_io", "cgroup_pressure"}
	resourceCgroupMemoryKinds  = []string{"anon", "file", "kernel", "sock", "slab", "shmem"}
	resourceCgroupMemoryEvents = []string{"low", "high", "max", "oom", "oom_kill", "oom_group_kill"}
	resourceCgroupIOTypes      = []string{"read", "write", "discard"}
	resourcePressureResources  = []string{"cpu", "memory", "io"}
	resourcePressureKinds      = []string{"some", "full"}
)

type resourceFamily struct {
	descriptor Descriptor
	values     [][]string
}

// resourceCatalog 业务作用：提前预留全部固定资源和健康状态标签，验证直方图完整展开可以参与统一出口。
// 参数说明：
// - config：当前进程及各类白名单配置。
// - probes：预先冻结的固定采集来源。
// 返回：有界目录，任一标签域或序列上限不满足时整份拒绝。
func resourceCatalog(config ResourceCollectorConfig, probes []resourceProbe) (*Catalog, error) {
	families := make([]resourceFamily, 0, 24)
	if config.Process {
		families = append(families,
			resourceMetric(resourceCPU, "当前进程累计 CPU 时间，微秒。", Counter, []string{"mode"}, []string{"user", "system"}),
			resourceMetric(resourceMemory, "当前进程内存；RSS、虚拟地址和峰值分别报告。", Gauge, []string{"kind"}, []string{"rss", "virtual", "peak_rss"}),
			resourceMetric(resourceThreads, "当前进程线程数。", Gauge, nil),
			resourceMetric(resourceFDs, "进程实际打开描述符及有限软上限。", Gauge, []string{"kind"}, []string{"open", "soft_limit"}),
			resourceMetric(resourceFaults, "当前进程累计缺页次数。", Counter, []string{"kind"}, []string{"minor", "major"}),
			resourceMetric(resourceSwitches, "当前进程累计上下文切换次数。", Counter, []string{"kind"}, []string{"voluntary", "involuntary"}),
			resourceMetric(resourceIOBytes, "区分系统调用字节与实际存储字节。", Counter, []string{"direction", "kind"}, resourceDirections, []string{"syscall", "storage"}),
			resourceMetric(resourceIOCalls, "当前进程累计读写系统调用次数。", Counter, []string{"direction"}, resourceDirections),
		)
	}
	if config.Cgroup {
		families = append(families, resourceCgroupFamilies(config.IODevices)...)
	}
	if len(config.Filesystems) != 0 {
		aliases := slices.Sorted(maps.Keys(config.Filesystems))
		amounts := []string{"size", "free", "available"}
		families = append(families,
			resourceMetric(resourceFSBytes, "白名单文件系统的总量、空闲与当前调用者可用空间。", Gauge, []string{"mount", "kind"}, aliases, amounts),
			resourceMetric(resourceFSInodes, "白名单文件系统的 inode 总量与可用数量。", Gauge, []string{"mount", "kind"}, aliases, amounts),
			resourceMetric(resourceFSReadonly, "白名单文件系统实际只读挂载状态。", Gauge, []string{"mount"}, aliases),
		)
	}
	if len(config.NetworkInterfaces) != 0 {
		aliases := slices.Sorted(maps.Keys(config.NetworkInterfaces))
		labels := []string{"interface", "direction"}
		families = append(families,
			resourceMetric(resourceNetBytes, "当前网络命名空间白名单接口累计字节。", Counter, labels, aliases, resourceNetDirections),
			resourceMetric(resourceNetPackets, "当前网络命名空间白名单接口累计报文数。", Counter, labels, aliases, resourceNetDirections),
			resourceMetric(resourceNetErrors, "当前网络命名空间白名单接口累计错误数。", Counter, labels, aliases, resourceNetDirections),
			resourceMetric(resourceNetDropped, "当前网络命名空间白名单接口累计丢弃数。", Counter, labels, aliases, resourceNetDirections),
		)
	}
	if len(probes) != 0 {
		ids := make([]string, len(probes))
		for i, probe := range probes {
			ids[i] = probe.id
		}
		families = append(families,
			resourceMetric(resourceAvailable, "资源来源具有未过期成功样本时为一。", Gauge, []string{"collector"}, ids),
			resourceMetric(resourceState, "资源采集状态，区分未初始化、不支持、不可用、过期与正常。", Gauge, []string{"collector", "state"}, ids, resourceStates),
			resourceMetric(resourceErrors, "资源来源采样失败累计次数。", Counter, []string{"collector"}, ids),
			resourceMetric(resourceLastSuccess, "资源来源最近成功采样的 Unix 秒时间戳。", Gauge, []string{"collector"}, ids),
		)
		duration := resourceMetric(resourceDuration, "资源采样实际耗时。", Histogram, []string{"collector"}, ids)
		duration.descriptor.Unit = "seconds"
		duration.descriptor.HistogramBounds = resourceDurations
		families = append(families, duration)
	}
	configs := make([]FamilyConfig, 0, len(families))
	for _, family := range families {
		domain, err := NewLabelDomain(LabelDomainConfig{
			LabelNames: family.descriptor.LabelNames,
			Values:     family.values,
			Limits:     DefaultLabelDomainLimits(),
		})
		if err != nil {
			return nil, err
		}
		configs = append(configs, FamilyConfig{
			Descriptor:   family.descriptor,
			MaxLabelSets: uint64(len(family.values)),
			Domain:       domain,
		})
	}
	return NewCatalog(configs, DefaultLimits())
}

// resourceCgroupFamilies 业务作用：按控制器和固定白名单预留有限时间序列，不从当前内核结果反推容量。
// 参数说明：
// - devices：已审核的固定设备别名到内核设备号映射。
// 返回：cgroup 基础固定族及白名单实际需要的设备标签域。
func resourceCgroupFamilies(devices map[string]string) []resourceFamily {
	kind := []string{"kind"}
	memory := append([]string{"current", "limit", "swap", "swap_limit"}, resourceCgroupMemoryKinds...)
	families := []resourceFamily{
		resourceMetric(resourceCgroupCPUTime, "当前进程所属可见 cgroup 累计 CPU 时间，微秒。", Counter, []string{"mode"}, []string{"total", "user", "system"}),
		resourceMetric(resourceCgroupThrottled, "可见 cgroup 累计 CPU 节流时间，微秒。", Counter, nil),
		resourceMetric(resourceCgroupPeriods, "可见 cgroup CPU 调度周期与节流周期。", Counter, kind, []string{"total", "throttled"}),
		resourceMetric(resourceCgroupCores, "可见 cgroup 本级有限 CPU 配额核数。", Gauge, nil),
		resourceMetric(resourceCgroupMemBytes, "可见 cgroup 内存分项与有限上限。", Gauge, kind, memory),
		resourceMetric(resourceCgroupMemEvents, "可见 cgroup 内存压力和 OOM 事件累计次数。", Counter, kind, resourceCgroupMemoryEvents),
		resourceMetric(resourceCgroupProcesses, "可见 cgroup 进程线程数量与有限上限。", Gauge, kind, []string{"current", "limit"}),
		resourceMetric(resourceCgroupPressureDuration, "可见 cgroup 压力累计等待时间，微秒。", Counter, []string{"resource", "kind"}, resourcePressureResources, resourcePressureKinds),
	}
	if len(devices) > 0 {
		aliases := slices.Sorted(maps.Keys(devices))
		labels := []string{"device", "direction"}
		families = append(families,
			resourceMetric(resourceCgroupIOBytes, "可见 cgroup 白名单设备累计读写及丢弃字节。", Counter, labels, aliases, resourceCgroupIOTypes),
			resourceMetric(resourceCgroupIOOps, "可见 cgroup 白名单设备累计读写及丢弃次数。", Counter, labels, aliases, resourceCgroupIOTypes),
		)
	}
	return families
}

// resourceMetric 业务作用：由固定标签的有限集合建立全部许可元组，不接受内核文本动态增加标签。
// 参数说明：
// - name：公开指标族名。
// - help：指标值的业务解释。
// - kind：公开指标类型。
// - labels：固定且有序的标签名。
// - choices：各标签的允许值，已由配置上限或静态定义限制。
// 返回：可以在启动时审计的固定族及许可元组。
func resourceMetric(name, help string, kind Kind, labels []string, choices ...[]string) resourceFamily {
	values := [][]string{{}}
	for _, allowed := range choices {
		next := make([][]string, 0, len(values)*len(allowed))
		for _, tuple := range values {
			for _, value := range allowed {
				next = append(next, append(slices.Clone(tuple), value))
			}
		}
		values = next
	}
	return resourceFamily{
		descriptor: Descriptor{
			Name:       name,
			Help:       help,
			Kind:       kind,
			LabelNames: labels,
		},
		values: values,
	}
}

// resourceGauge 业务作用：用当前观测值和原有限标签生成资源仪表样本。
// 参数说明：
// - name：目录中已有的仪表族。
// - value：实际读到的数值。
// - labels：本次观测自身的固定标签。
// 返回：仪表样本，发布前将按原目录审计。
func resourceGauge(name string, value float64, labels ...Label) Sample {
	return Sample{
		Name:   name,
		Kind:   Gauge,
		Labels: labels,
		Gauge:  value,
	}
}

// resourceCounter 业务作用：保留真实内核累计数供查询侧计算速率和识别重置。
// 参数说明：
// - name：已有计数器族。
// - value：实际内核累计数。
// - labels：本次观测自身的固定标签。
// 返回：计数器样本，发布前将按原目录审计。
func resourceCounter(name string, value uint64, labels ...Label) Sample {
	return Sample{
		Name:    name,
		Kind:    Counter,
		Labels:  labels,
		Counter: value,
	}
}

// resourceLabel 业务作用：把白名单或固定维度投影为单个精确标签。
// 参数说明：
// - name：已声明维度名。
// - value：允许的实际别名或预定义观察值。
// 返回：只有一个原维度的标签集合，可与其它固定维度合并。
func resourceLabel(name, value string) []Label {
	return []Label{{
		Name:  name,
		Value: value,
	}}
}
