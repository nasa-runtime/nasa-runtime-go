package job

import (
	"encoding/hex"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	MaxDefinitionCodecs = 32
	MaxSchemaIDBytes    = 1024
	MaxSchemaInputBytes = 4096
)

var ErrDefinition = errors.New("nadis/job: definition declaration rejected")

type DefinitionConfig struct {
	Name                       string
	WorkerName                 string
	Trigger                    Trigger
	Cron                       string
	Zone                       string
	FixedRateMillis            int64
	FixedDelayMillis           int64
	Concurrency                Concurrency
	Misfire                    Misfire
	TimeoutMillis              int64
	MaxAttempts                int32
	RetryDelayMillis           int64
	ContractRevision           int64
	SchemaID                   string
	Codecs                     []WireCodec
	FanoutReceiptTimeoutMillis int64
	FanoutReceiptMaxRetries    int32
	FanoutFailurePolicy        FanoutFailurePolicy
	DefinitionRevision         int64
}

type DefinitionDescription struct {
	Qualifier                  string
	Namespace                  string
	Name                       string
	WorkerName                 string
	Trigger                    Trigger
	ScheduleType               ScheduleType
	Cron                       string
	Zone                       string
	IntervalMillis             int64
	Concurrency                Concurrency
	Misfire                    Misfire
	TimeoutMillis              int64
	MaxAttempts                int32
	RetryDelayMillis           int64
	ContractRevision           int64
	SchemaID                   string
	Codecs                     []WireCodec
	FanoutReceiptTimeoutMillis int64
	FanoutReceiptMaxRetries    int32
	FanoutFailurePolicy        FanoutFailurePolicy
	DefinitionRevision         int64
	WorkerKey                  string
	WireCodecs                 string
	DefinitionDigest           string
}

type Definition struct {
	state *definitionState
}

type definitionState struct {
	source      *keyspaceState
	description DefinitionDescription
	cron        *cronState
}

// DefaultDefinitionConfig 业务作用：提供与共享定义builder一致的手工调度默认值，每次交付独立编码声明供应用显式调整。
// 参数说明：
// - name：尚待NewDefinition规范化并核对的任务名。
// 返回：Scheduled、手工调度、SerialQueue、FireOnceNow、JSON及固定执行预算的独立配置；不验证名称或登记任务。
func DefaultDefinitionConfig(name string) DefinitionConfig {
	return DefinitionConfig{
		Name:                       name,
		Trigger:                    TriggerScheduled,
		Concurrency:                ConcurrencySerialQueue,
		Misfire:                    MisfireFireOnceNow,
		TimeoutMillis:              120000,
		MaxAttempts:                3,
		RetryDelayMillis:           10000,
		ContractRevision:           1,
		Codecs:                     []WireCodec{WireCodecJSON},
		FanoutReceiptTimeoutMillis: 2000,
		FanoutReceiptMaxRetries:    3,
		FanoutFailurePolicy:        FanoutReassignOnFailure,
		DefinitionRevision:         1,
	}
}

// NewDefinition 业务作用：在原Keyspace内冻结数字Cron及IANA时区、手工、固定周期或Fanout-only定义，使语义、能力路由和同修订冲突摘要来自同一声明。
// 参数说明：
// - config：显式默认配置或完整合法声明；Cron使用冻结IANA时区，空Zone默认UTC，非Cron只接受UTC；Cron、固定速率与延迟互斥，编码非空且最多32项。
// 返回：不可变定义；名称、策略、预算、Cron、时区或组合不成立整体拒绝，不创建Redis记录、安装Handler或取得调度权。
func (k *Keyspace) NewDefinition(config DefinitionConfig) (*Definition, error) {
	source, err := k.layout()
	if err != nil {
		return nil, err
	}
	name, err := NormalizeName(config.Name)
	if err != nil {
		return nil, err
	}
	triggerName, err := config.Trigger.WireName()
	if err != nil {
		return nil, err
	}
	concurrencyName, err := config.Concurrency.WireName()
	if err != nil {
		return nil, err
	}
	misfireName, err := config.Misfire.WireName()
	if err != nil {
		return nil, err
	}
	failureName, err := config.FanoutFailurePolicy.WireName()
	if err != nil {
		return nil, err
	}
	cronText, cronPlan, err := prepareCron(config.Cron, config.Zone)
	if err != nil {
		return nil, err
	}
	zone := "UTC"
	if cronPlan != nil {
		zone = cronPlan.zone
	}
	invalidSchedule := config.FixedRateMillis < 0 || config.FixedDelayMillis < 0 || config.FixedRateMillis > 0 && config.FixedDelayMillis > 0
	invalidCronCombination := cronPlan != nil && (config.FixedRateMillis > 0 || config.FixedDelayMillis > 0)
	invalidExecution := config.TimeoutMillis <= 0 || config.MaxAttempts <= 0 || config.RetryDelayMillis <= 0
	invalidRevision := config.ContractRevision <= 0 || config.DefinitionRevision <= 0
	invalidReceipt := config.FanoutReceiptTimeoutMillis <= 0 || config.FanoutReceiptMaxRetries < 0
	// 无效时间、修订和attempt必须在形成任何可交付定义前拒绝，不能通过零值默认开放另一套执行语义。
	if invalidSchedule || invalidCronCombination || invalidExecution || invalidRevision || invalidReceipt {
		return nil, ErrDefinition
	}
	schedule := ScheduleManual
	interval := int64(0)
	if config.Trigger == TriggerFanoutOnly {
		// 定向能力不能同时进入普通周期调度，避免同一声明在集群形成两类触发责任。
		if cronPlan != nil || config.FixedRateMillis != 0 || config.FixedDelayMillis != 0 {
			return nil, ErrDefinition
		}
		schedule = ScheduleFanoutOnly
	} else if cronPlan != nil {
		schedule = ScheduleCron
	} else if config.FixedRateMillis != 0 {
		schedule, interval = ScheduleFixedRate, config.FixedRateMillis
	} else if config.FixedDelayMillis != 0 {
		schedule, interval = ScheduleFixedDelay, config.FixedDelayMillis
	}
	workerName := name
	if config.Trigger != TriggerFanoutOnly {
		if len(config.WorkerName) > MaxNameInputBytes {
			return nil, ErrName
		}
		if strings.Trim(config.WorkerName, " \t\r\n\v\f") != "" {
			workerName, err = NormalizeName(config.WorkerName)
			if err != nil {
				return nil, err
			}
		}
	}
	schema, err := definitionSchema(config.SchemaID, workerName)
	if err != nil {
		return nil, err
	}
	codecs, wireCodecs, err := definitionCodecs(config.Codecs)
	if err != nil {
		return nil, err
	}
	workerKey, err := WorkerKey(workerName)
	if err != nil {
		return nil, err
	}
	scheduleName, err := schedule.WireName()
	if err != nil {
		return nil, err
	}
	// 编码集合的摘要段保留原前导逗号，不能直接用持久wireCodecs文本替代这一个协议字段。
	digest := framedJobDigest(
		name,
		workerName,
		triggerName,
		scheduleName,
		cronText,
		zone,
		strconv.FormatInt(interval, 10),
		concurrencyName,
		misfireName,
		strconv.FormatInt(config.TimeoutMillis, 10),
		strconv.FormatInt(int64(config.MaxAttempts), 10),
		strconv.FormatInt(config.RetryDelayMillis, 10),
		strconv.FormatInt(config.ContractRevision, 10),
		schema,
		","+wireCodecs,
		strconv.FormatInt(config.FanoutReceiptTimeoutMillis, 10),
		strconv.FormatInt(int64(config.FanoutReceiptMaxRetries), 10),
		failureName,
	)
	description := DefinitionDescription{
		Qualifier:                  source.config.Qualifier,
		Namespace:                  source.config.Namespace,
		Name:                       name,
		WorkerName:                 workerName,
		Trigger:                    config.Trigger,
		ScheduleType:               schedule,
		Cron:                       cronText,
		Zone:                       zone,
		IntervalMillis:             interval,
		Concurrency:                config.Concurrency,
		Misfire:                    config.Misfire,
		TimeoutMillis:              config.TimeoutMillis,
		MaxAttempts:                config.MaxAttempts,
		RetryDelayMillis:           config.RetryDelayMillis,
		ContractRevision:           config.ContractRevision,
		SchemaID:                   schema,
		Codecs:                     codecs,
		FanoutReceiptTimeoutMillis: config.FanoutReceiptTimeoutMillis,
		FanoutReceiptMaxRetries:    config.FanoutReceiptMaxRetries,
		FanoutFailurePolicy:        config.FanoutFailurePolicy,
		DefinitionRevision:         config.DefinitionRevision,
		WorkerKey:                  workerKey,
		WireCodecs:                 wireCodecs,
		DefinitionDigest:           hex.EncodeToString(digest[:]),
	}
	return &Definition{state: &definitionState{
		source:      source,
		description: description,
		cron:        cronPlan,
	}}, nil
}

// Description 业务作用：交付原定义的完整规范语义与摘要副本，使观察者不能改绑来源或改写当前编码集合。
// 参数说明: 无。
// 返回：含独立Codecs切片的描述；空或零句柄拒绝，描述本身不授予登记、调度或执行权限。
func (d *Definition) Description() (DefinitionDescription, error) {
	if d == nil || d.state == nil {
		return DefinitionDescription{}, ErrDefinition
	}
	description := d.state.description
	description.Codecs = append([]WireCodec(nil), description.Codecs...)
	return description, nil
}

// definitionSchema 业务作用：以共同首尾空白规则冻结有界Schema身份，不以Unicode裁剪差异或隐式规范化改变跨语言摘要。
// 参数说明：
// - value：原Schema声明，最多MaxSchemaInputBytes，空白声明使用能力名。
// - workerName：已经规范的最终能力名。
// 返回：独立合法UTF8文本，最多MaxSchemaIDBytes；控制字符、非共同外围空白或超量拒绝，不解析业务Schema。
func definitionSchema(value, workerName string) (string, error) {
	if len(value) > MaxSchemaInputBytes || !utf8.ValidString(value) {
		return "", ErrDefinition
	}
	schema := strings.Trim(value, " \t\r\n\v\f")
	if schema == "" {
		return workerName, nil
	}
	if len(schema) > MaxSchemaIDBytes {
		return "", ErrDefinition
	}
	first, _ := utf8.DecodeRuneInString(schema)
	last, _ := utf8.DecodeLastRuneInString(schema)
	if unicode.IsSpace(first) || unicode.IsSpace(last) {
		return "", ErrDefinition
	}
	for _, character := range schema {
		if unicode.IsControl(character) {
			return "", ErrDefinition
		}
	}
	return strings.Clone(schema), nil
}

// definitionCodecs 业务作用：先核对有界非空编码声明，再以共享线名排序去重，避免同一集合形成不同定义摘要。
// 参数说明：
// - values：最多MaxDefinitionCodecs的稳定编码声明，允许重复但不允许未知值。
// 返回：独立排序集合与普通逗号文本；非法或空声明整体拒绝，不选择业务解码器。
func definitionCodecs(values []WireCodec) ([]WireCodec, string, error) {
	if len(values) == 0 || len(values) > MaxDefinitionCodecs {
		return nil, "", ErrDefinition
	}
	var jsonCodec, protobufCodec, rawCodec bool
	for _, value := range values {
		switch value {
		case WireCodecJSON:
			jsonCodec = true
		case WireCodecProtobuf:
			protobufCodec = true
		case WireCodecRaw:
			rawCodec = true
		default:
			return nil, "", ErrWireValue
		}
	}
	var codecs []WireCodec
	var names []string
	if jsonCodec {
		codecs, names = append(codecs, WireCodecJSON), append(names, "JSON")
	}
	if protobufCodec {
		codecs, names = append(codecs, WireCodecProtobuf), append(names, "PROTOBUF")
	}
	if rawCodec {
		codecs, names = append(codecs, WireCodecRaw), append(names, "RAW")
	}
	return codecs, strings.Join(names, ","), nil
}

// String 业务作用：默认展示不展开原来源、Schema或定义语义。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d Definition) String() string {
	return "job.Definition"
}

// GoString 业务作用：详细格式化同样保持原定义材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (d Definition) GoString() string {
	return d.String()
}

// LogValue 业务作用：结构日志不隐式读取定义或输入Schema。
// 参数说明: 无。
// 返回：固定摘要，不执行登记或状态读取。
func (d Definition) LogValue() slog.Value {
	return slog.StringValue(d.String())
}
