package namapper_core

import "context"

// Prometheus 业务作用：把原缓存事件快照编码成完整有界Prometheus文本，不让出口自行扩张字段或丢弃零值事件。
// 参数说明：
// - ctx：覆盖只读采集与编码的原预算，取消不交付部分文本。
// - limits：完整正文的独立字节预算，须为1至MaxMapperPrometheusBytes。
// 返回：独立HELP、TYPE与样本文本，计数保持原uint64；无效、超限或取消返回nil及错误，不执行I/O或挂载HTTP入口。
func (s *MapperCacheMetricsSource) Prometheus(ctx context.Context, limits MapperPrometheusLimits) ([]byte, error) {
	if ctx == nil || s == nil || s.state == nil || limits.MaxBytes < 1 || limits.MaxBytes > MaxMapperPrometheusBytes {
		return nil, ErrMapperMetricsInvalid
	}
	// 宿主取消检查不能改绑采集来源，固定原状态后再进入Snapshot和编码预算。
	frozen := MapperCacheMetricsSource{state: s.state}
	samples, err := frozen.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	descriptors, err := frozen.Descriptors()
	if err != nil {
		return nil, err
	}
	buffer := mapperPrometheusBuffer{
		data: make([]byte, 0, min(limits.MaxBytes, 4096)),
		max:  limits.MaxBytes,
	}
	for _, descriptor := range descriptors {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		buffer.text("# HELP ")
		buffer.text(descriptor.Name)
		buffer.text(" ")
		buffer.escaped(descriptor.Help, false)
		buffer.text("\n# TYPE ")
		buffer.text(descriptor.Name)
		buffer.text(" ")
		buffer.text(string(descriptor.Kind))
		buffer.text("\n")
		for _, sample := range samples {
			if sample.Name != descriptor.Name {
				continue
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			buffer.sample(sample)
			if buffer.err != nil {
				// 字节预算必须覆盖完整固定域，不能把已写出的前缀当成一次有效采集。
				return nil, buffer.err
			}
		}
		if buffer.err != nil {
			return nil, buffer.err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return buffer.data[:len(buffer.data):len(buffer.data)], nil
}
