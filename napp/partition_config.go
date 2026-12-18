package napp

import (
	"bytes"
	"io"
	"math/bits"
	"runtime"
	"time"

	"gopkg.in/yaml.v3"
	"nasa/napart"
)

type partitionSettings struct {
	Partitions  *int  `yaml:"partitions"`
	Queue       *int  `yaml:"queue_capacity_per_type"`
	QueueAlias  *int  `yaml:"queue_capacity"`
	Global      *int  `yaml:"global_inflight"`
	States      *int  `yaml:"max_type_states"`
	StatesAlias *int  `yaml:"max_lanes"`
	Evidence    *int  `yaml:"frozen_evidence_capacity"`
	Timeout     *int  `yaml:"shutdown_timeout_ms"`
	Critical    *bool `yaml:"critical"`
	Force       *bool `yaml:"force_on_timeout"`
}

// ParsePartitionOptions 业务作用：读取单个 partition 配置节，统一扁平与命名执行域。
// 参数说明：
// - section：只包含分区声明的 YAML 或 JSON 文本。
// 返回：静态计划可交给 NewPartitionComponent，混合格式、重名、未知字段及容量非法时拒绝。
func ParsePartitionOptions(section []byte) (PartitionOptions, error) {
	var root yaml.Node
	decoder := yaml.NewDecoder(bytes.NewReader(section))
	if decoder.Decode(&root) != nil || len(root.Content) != 1 || root.Content[0].Kind != yaml.MappingNode || decoder.Decode(new(yaml.Node)) != io.EOF {
		return PartitionOptions{}, ErrPartitionPlan
	}
	var named struct {
		Default *string                       `yaml:"default_runner"`
		Runners map[string]*partitionSettings `yaml:"runners"`
	}
	options := PartitionOptions{DefaultRunner: napart.DefaultRunner}
	decoder = yaml.NewDecoder(bytes.NewReader(section))
	decoder.KnownFields(true)
	if decoder.Decode(&named) != nil || named.Runners == nil {
		var flat partitionSettings
		decoder = yaml.NewDecoder(bytes.NewReader(section))
		decoder.KnownFields(true)
		if decoder.Decode(&flat) != nil {
			return PartitionOptions{}, ErrPartitionPlan
		}
		named.Runners = map[string]*partitionSettings{napart.DefaultRunner: &flat}
	} else if named.Default != nil {
		if *named.Default == "" {
			return PartitionOptions{}, ErrPartitionPlan
		}
		options.DefaultRunner = *named.Default
	}
	for name, settings := range named.Runners {
		if settings == nil {
			return PartitionOptions{}, ErrPartitionPlan
		}
		plan, err := settings.resolve(name)
		if err != nil {
			return PartitionOptions{}, err
		}
		options.Runners = append(options.Runners, plan)
	}
	// 与代码声明使用同一容量、名称与默认域约束，配置阶段不启动任何工作。
	component, err := NewPartitionComponent(options)
	if err != nil {
		return PartitionOptions{}, err
	}
	options.Runners = component.partitionPlan.names
	return options, nil
}

// resolve 业务作用：拒绝相互冲突的别名，合并受管域的容量和停机默认值。
// 参数说明：
// - name：配置映射中的执行域名称。
// 返回：显式零容量和越界期限保留为配置失败，合法参数形成独立计划。
func (s partitionSettings) resolve(name string) (PartitionPlan, error) {
	if (s.Queue != nil && s.QueueAlias != nil) || (s.States != nil && s.StatesAlias != nil) {
		return PartitionPlan{}, ErrPartitionPlan
	}
	if s.Queue == nil {
		s.Queue = s.QueueAlias
	}
	if s.States == nil {
		s.States = s.StatesAlias
	}
	p := PartitionPlan{
		Name:             name,
		Partitions:       min(runtime.GOMAXPROCS(0)*2, 65536),
		QueuePerType:     65536,
		EvidenceCapacity: 1024,
		ShutdownTimeout:  2 * time.Second,
		NonCritical:      s.Critical != nil && !*s.Critical,
		DisableForce:     s.Force != nil && !*s.Force,
	}
	if s.Partitions != nil {
		p.Partitions = *s.Partitions
	}
	if p.Partitions < 1 || p.Partitions > 65536 {
		return PartitionPlan{}, ErrPartitionPlan
	}
	p.Partitions = 1 << bits.Len(uint(p.Partitions-1))
	p.MaxTypeStates = max(4096, p.Partitions)
	p.GlobalInflight = int(min(int64(p.Partitions)*65537, 1048576))
	if s.Queue != nil {
		p.QueuePerType = *s.Queue
	}
	if s.Global != nil {
		p.GlobalInflight = *s.Global
	}
	if s.States != nil {
		p.MaxTypeStates = *s.States
	}
	if s.Evidence != nil {
		p.EvidenceCapacity = *s.Evidence
	}
	if s.Timeout != nil {
		if *s.Timeout <= 0 || int64(*s.Timeout) > int64(365*24*time.Hour/time.Millisecond) {
			return PartitionPlan{}, ErrPartitionPlan
		}
		p.ShutdownTimeout = time.Duration(*s.Timeout) * time.Millisecond
	}
	return p, nil
}
