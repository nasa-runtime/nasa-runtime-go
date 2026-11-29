package nametrics_core

import "strings"

// resourceNetwork 业务作用：读取当前网络命名空间的受限接口统计，不把共享流量归给单个进程。
// 参数说明：
// - budget：内核文本允许的最大字节数。
// - alias：固定公开接口别名。
// - device：白名单中明确指定的内核接口名。
// 返回：双向累计量或不可用状态，未知接口和截断读取不补零。
func resourceNetwork(budget int, alias, device string) ([]Sample, string) {
	text, err := readResourceKernelFile("/proc/self/net/dev", budget)
	if err != nil {
		return nil, "unavailable"
	}
	return resourceNetworkFields(text, alias, device)
}

// resourceNetworkFields 业务作用：只投影唯一匹配的完整接口行，禁止内核枚举增加公开标签。
// 参数说明：
// - text：受限的原内核表。
// - alias：公开固定标签值。
// - device：需要精确匹配的内核名称。
// 返回：收发方向的字节、报文、错误及丢弃。畸形、重复或缺失接口不可用。
func resourceNetworkFields(text, alias, device string) ([]Sample, string) {
	var header int
	var output []Sample
	for line := range strings.SplitSeq(strings.TrimSuffix(text, "\n"), "\n") {
		if header < 2 {
			header++
			continue
		}
		name, statistics, found := strings.Cut(line, ":")
		if !found {
			return nil, "unavailable"
		}
		if strings.TrimSpace(name) != device {
			continue
		}
		fields := strings.Fields(statistics)
		if len(fields) != 16 || output != nil {
			return nil, "unavailable"
		}
		var values [16]uint64
		for i, field := range fields {
			value, err := resourceUnsigned(field)
			if err != nil {
				return nil, "unavailable"
			}
			values[i] = value
		}
		fixed := resourceLabel("interface", alias)[0]
		for side, direction := range resourceNetDirections {
			label := resourceLabel("direction", direction)[0]
			for offset, family := range []string{resourceNetBytes, resourceNetPackets, resourceNetErrors, resourceNetDropped} {
				output = append(output, resourceCounter(family, values[side*8+offset], fixed, label))
			}
		}
	}
	if output == nil {
		return nil, "unavailable"
	}
	return output, "ready"
}
