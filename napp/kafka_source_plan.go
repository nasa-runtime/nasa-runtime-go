package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"nasa/nafka"
	"nasa/naml"
)

var ErrKafkaSourcePlanInvalid = errors.New("napp: invalid Kafka source declaration")

// KafkaSourceDeclaration 绑定 Kafka 来源名称、业务主题以及独立的生产 lane。
type KafkaSourceDeclaration struct {
	Name               string
	Config             nafka.SourceConfig
	MonitorInterval    time.Duration
	ProducerProbeTopic string
	ConsumersDisabled  bool
}

// KafkaSourcePlanFields 描述原配置快照内的启用状态和按名称排序的完整来源。
type KafkaSourcePlanFields struct {
	SnapshotVersion uint64
	Enabled         bool
	Sources         []KafkaSourceDeclaration
}

// KafkaSourcePlan 是当前配置树里 Kafka 来源的冻结计划，可在宿主准备阶段统一装配。
type KafkaSourcePlan struct {
	fields *KafkaSourcePlanFields
}

type parsedKafkaSource struct {
	KafkaSourceDeclaration
	security kafkaSourceSecurity
}

// ParseKafkaSourcePlan 业务作用：从原配置解析 `kafka` 或 `kafkas`，核对整批来源后才交付计划。
// 参数说明：
// - ctx：全部配置投影和本地校验的共同期限。
// - source：已经由 naml 解析的原配置。
// 返回：独立来源计划；冲突、缺失或任一来源不合法时无部分计划，不打开 Kafka 连接。
func ParseKafkaSourcePlan(ctx context.Context, source *naml.Resolution) (*KafkaSourcePlan, error) {
	if source == nil || source.Report().Nodes == 0 {
		return nil, ErrKafkaSourcePlanInvalid
	}
	original := *source
	return parseKafkaSourcePlan(ctx, &original, 0)
}

// KafkaSourcePlan 业务作用：将 Kafka 来源声明绑定到当前原配置版本，避免拼接两个快照。
// 参数说明：
// - ctx：本次解析和校验的共同期限。
// 返回：带当前配置版本的完整计划。无效快照或非法配置无法创建来源。
func (s *ConfigSnapshot) KafkaSourcePlan(ctx context.Context) (*KafkaSourcePlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		return nil, ErrConfigSnapshotInvalid
	}
	original, version := *s.resolution, s.version
	return parseKafkaSourcePlan(ctx, &original, version)
}

// parseKafkaSourcePlan 业务作用：按互斥配置根及权威来源名创建有界、稳定顺序的计划。
// 参数说明：
// - ctx：不会为每个声明重新增加的总期限。
// - source：已捕获的原配置。
// - version：原配置快照版本，直接配置入口为零。
// 返回：关闭时交付无来源计划，启用时只有完整验证后才交付，解析不创建实际资源。
func parseKafkaSourcePlan(ctx context.Context, source *naml.Resolution, version uint64) (*KafkaSourcePlan, error) {
	if ctx == nil {
		return nil, ErrKafkaSourcePlanInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	kafka, single, err := source.Lookup(ctx, "kafka")
	if err != nil {
		return nil, err
	}
	kafkas, multiple, err := source.Lookup(ctx, "kafkas")
	if err != nil {
		return nil, err
	}
	if single == multiple {
		// 两个根都是来源权威，不能用优先级覆盖冲突或臆造默认 broker。
		return nil, ErrKafkaSourcePlanInvalid
	}
	fields := &KafkaSourcePlanFields{
		SnapshotVersion: version,
		Enabled:         true,
	}
	var pending []parsedKafkaSource
	if single {
		declaration, ok := kafka.(map[string]any)
		if !ok {
			return nil, ErrKafkaSourcePlanInvalid
		}
		if value, found := declaration["enabled"]; found {
			enabled, ok := value.(bool)
			if !ok || !enabled && len(declaration) != 1 {
				return nil, ErrKafkaSourcePlanInvalid
			}
			fields.Enabled = enabled
			delete(declaration, "enabled")
		}
		if fields.Enabled {
			client, err := parseKafkaSource("", declaration)
			if err != nil {
				return nil, err
			}
			pending = []parsedKafkaSource{client}
		}
	} else {
		clients, ok := kafkas.(map[string]any)
		if !ok || len(clients) == 0 || len(clients) > 64 {
			return nil, ErrKafkaSourcePlanInvalid
		}
		pending = make([]parsedKafkaSource, 0, len(clients))
		for _, name := range slices.Sorted(maps.Keys(clients)) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			declaration, ok := clients[name].(map[string]any)
			if !ok || name == "" {
				return nil, ErrKafkaSourcePlanInvalid
			}
			client, err := parseKafkaSource(name, declaration)
			if err != nil {
				return nil, err
			}
			pending = append(pending, client)
		}
	}
	// 全部来源声明兼容后才能读取证书或私钥，避免局部合法的候选提前取得材料。
	for _, client := range pending {
		if err := client.security.apply(ctx, &client.Config.Producer); err != nil {
			return nil, err
		}
		fields.Sources = append(fields.Sources, client.KafkaSourceDeclaration)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &KafkaSourcePlan{fields: fields}, nil
}

// parseKafkaSource 业务作用：把独立配置节点转换到同一个 Kafka 来源合同并复用实际客户端约束。
// 参数说明：
// - name：多来源映射提供的权威名称，单来源由自身声明。
// - declaration：独立原配置节点。
// 返回：已经通过本地结构校验的来源和待加载的安全材料声明。不访问文件或 broker。
func parseKafkaSource(name string, declaration map[string]any) (parsedKafkaSource, error) {
	var config nafka.SourceConfig
	var security kafkaSourceSecurity
	container := kafkaContainerSettings{monitorInterval: 500 * time.Millisecond}
	for field, value := range declaration {
		switch field {
		case "client_name":
			actual, ok := value.(string)
			if !ok || actual == "" || name != "" && name != actual {
				return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
			}
			config.Producer.Name = actual
		case "bootstrap_servers":
			text, ok := value.(string)
			if !ok || strings.Count(text, ",") >= 128 {
				return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
			}
			config.Producer.Brokers = strings.Split(text, ",")
			for i, endpoint := range config.Producer.Brokers {
				config.Producer.Brokers[i] = strings.TrimSpace(endpoint)
			}
		case "group_id":
			group, ok := value.(string)
			if !ok || group == "" {
				return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
			}
			config.DefaultConsumerGroup = group
		case "topics":
			values, ok := value.([]any)
			if !ok || len(values) == 0 || len(values) > 1024 {
				return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
			}
			for _, item := range values {
				topic, ok := item.(string)
				if !ok {
					return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
				}
				config.Producer.Topics = append(config.Producer.Topics, topic)
			}
		case "producer":
			if err := decodeKafkaProducer(value, &config); err != nil {
				return parsedKafkaSource{}, err
			}
		case "security":
			declared, err := decodeKafkaSourceSecurity(value)
			if err != nil {
				return parsedKafkaSource{}, err
			}
			security = declared
		case "behavior":
			fields, ok := value.(map[string]any)
			if !ok {
				return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
			}
			for field, value := range fields {
				instance, ok := value.(string)
				if field != "broadcast_instance_id" || !ok || instance == "" {
					return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
				}
				config.BroadcastInstanceID = instance
			}
		case "container":
			var err error
			container, err = parseKafkaContainer(value)
			if err != nil {
				return parsedKafkaSource{}, err
			}
		default:
			return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
		}
	}
	if config.Producer.Name == "" {
		if name == "" {
			name = nafka.DefaultSource
		}
		config.Producer.Name = name
	}
	if err := config.Validate(); err != nil {
		return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
	}
	if container.producerProbe != "" && !slices.Contains(config.Producer.Topics, container.producerProbe) {
		return parsedKafkaSource{}, ErrKafkaSourcePlanInvalid
	}
	return parsedKafkaSource{
		KafkaSourceDeclaration: KafkaSourceDeclaration{
			Name:               config.Producer.Name,
			Config:             config,
			MonitorInterval:    container.monitorInterval,
			ProducerProbeTopic: container.producerProbe,
			ConsumersDisabled:  container.consumersDisabled,
		},
		security: security,
	}, nil
}

// Fields 业务作用：供宿主观察来源计划和原配置版本，隔离调用方对副本的修改。
// 参数说明: 无。
// 返回：独立的按名有序配置列表；无效计划拒绝。
func (p *KafkaSourcePlan) Fields() (KafkaSourcePlanFields, error) {
	if p == nil || p.fields == nil {
		return KafkaSourcePlanFields{}, ErrKafkaSourcePlanInvalid
	}
	fields := *p.fields
	fields.Sources = slices.Clone(fields.Sources)
	for i := range fields.Sources {
		config := &fields.Sources[i].Config
		config.Producer.Brokers = slices.Clone(config.Producer.Brokers)
		config.Producer.Topics = slices.Clone(config.Producer.Topics)
		config.Lanes = maps.Clone(config.Lanes)
		if material := config.Producer.TLS; material != nil {
			copy := *material
			config.Producer.TLS = &copy
		}
		if identity := config.Producer.SASL; identity != nil {
			copy := *identity
			config.Producer.SASL = &copy
		}
	}
	return fields, nil
}

// Open 业务作用：按原计划准备独立 Kafka 来源目录，给宿主一个完整可关闭的所有者。
// 参数说明：
// - ctx：本次装配允许使用的范围。
// 返回：全部来源构造成功时返回目录。禁用声明不创建目录；装配取消或失败时收回已创建资源。
func (p *KafkaSourcePlan) Open(ctx context.Context) (*nafka.Sources, error) {
	if p == nil || p.fields == nil || ctx == nil {
		return nil, ErrKafkaSourcePlanInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !p.fields.Enabled {
		return nil, nil
	}
	configs := make(map[string]nafka.SourceConfig, len(p.fields.Sources))
	for _, declaration := range p.fields.Sources {
		configs[declaration.Name] = declaration.Config
	}
	directory, err := nafka.NewSources(configs)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		// 取消后不能发布半完成的 Kafka 目录，继续承担已构造资源的关闭责任。
		_ = directory.Close(context.Background())
		return nil, err
	}
	return directory, nil
}
