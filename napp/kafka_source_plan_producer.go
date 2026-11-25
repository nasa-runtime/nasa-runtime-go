package napp

import (
	"time"

	"nasa/nafka"
)

// decodeKafkaProducer 业务作用：固定默认发布配置及各命名 lane 的独立覆盖。
// 参数说明：
// - value：包含默认发布字段及可选 lanes 表的原节点。
// - config：接收已解析发布配置的来源声明。
// 返回：完整配置解析后写入声明，不允许将未知字段传给原生客户端绕过约束。
func decodeKafkaProducer(value any, config *nafka.SourceConfig) error {
	fields, ok := value.(map[string]any)
	if !ok {
		return ErrKafkaSourcePlanInvalid
	}
	var base nafka.ProducerLaneOverride
	for name, value := range fields {
		if name != "lanes" {
			if err := decodeKafkaProducerField(&base, name, value); err != nil {
				return err
			}
			continue
		}
		lanes, ok := value.(map[string]any)
		if !ok || len(lanes) > 32 {
			return ErrKafkaSourcePlanInvalid
		}
		config.Lanes = make(map[string]nafka.ProducerLaneOverride, len(lanes))
		for name, declaration := range lanes {
			fields, ok := declaration.(map[string]any)
			if !ok {
				return ErrKafkaSourcePlanInvalid
			}
			var lane nafka.ProducerLaneOverride
			for field, value := range fields {
				if err := decodeKafkaProducerField(&lane, field, value); err != nil {
					return err
				}
			}
			config.Lanes[name] = lane
		}
	}
	config.Producer.MaxRecords = base.MaxRecords
	config.Producer.MaxBytes = base.MaxBytes
	config.Producer.MaxRecordBytes = base.MaxRecordBytes
	config.Producer.RequestTimeout = base.RequestTimeout
	config.Producer.DeliveryTimeout = base.DeliveryTimeout
	config.Producer.Compression = base.Compression
	return nil
}

// decodeKafkaProducerField 业务作用：为默认及命名 lane 以同一单位读取允许覆盖的队列、时限和压缩字段。
// 参数说明：
// - settings：当前正在解析的物理 lane 声明。
// - field：已读取的原配置键。
// - value：该配置值的原标量。
// 返回：单项解析通过后写入声明。非法单位、超限和未知字段均拒绝。
func decodeKafkaProducerField(settings *nafka.ProducerLaneOverride, field string, value any) error {
	if field == "compression" {
		name, ok := value.(string)
		if !ok || name == "" {
			return ErrKafkaSourcePlanInvalid
		}
		settings.Compression = name
		return nil
	}
	// 先按原整数和协议上界验证，再乘以单位或缩窄到本机 int，避免溢出改变批准额度。
	switch field {
	case "queue_buffering_max_messages":
		return setKafkaProducerInt(&settings.MaxRecords, value, 65536, 1)
	case "queue_buffering_max_kbytes":
		return setKafkaProducerInt(&settings.MaxBytes, value, 1<<20, 1024)
	case "max_record_bytes":
		return setKafkaProducerInt(&settings.MaxRecordBytes, value, 64<<20, 1)
	case "request_timeout_ms", "delivery_timeout_ms":
		number, ok := readKafkaProducerInteger(value, uint64((24*time.Hour)/time.Millisecond))
		if !ok {
			return ErrKafkaSourcePlanInvalid
		}
		if field == "request_timeout_ms" {
			settings.RequestTimeout = time.Duration(number) * time.Millisecond
		} else {
			settings.DeliveryTimeout = time.Duration(number) * time.Millisecond
		}
		return nil
	default:
		return ErrKafkaSourcePlanInvalid
	}
}

// setKafkaProducerInt 业务作用：将已证实的有界整数写入使用条数或字节的 Kafka 配置。
// 参数说明：
// - destination：待写入的来源配置字段。
// - value：需要核验的原标量。
// - limit：输入单位下的上界，乘以单位后仍能放入 int。
// - unit：输入转换为目标值的倍数。
// 返回：通过时设置新值，原输入不满足时保持字段未修改并返回错误。
func setKafkaProducerInt(destination *int, value any, limit, unit uint64) error {
	number, ok := readKafkaProducerInteger(value, limit)
	if !ok {
		return ErrKafkaSourcePlanInvalid
	}
	*destination = int(number * unit)
	return nil
}

// readKafkaProducerInteger 业务作用：严格读取 naml 原整数，避免把文本、布尔或小数当作容量和时间预算。
// 参数说明：
// - value：配置快照原标量。
// - maximum：当前 Kafka 入口接受的正整数上界。
// 返回：在 1 到上界之间交付原值和 true，其它情况拒绝。
func readKafkaProducerInteger(value any, maximum uint64) (uint64, bool) {
	switch number := value.(type) {
	case int64:
		return uint64(number), number > 0 && uint64(number) <= maximum
	case uint64:
		return number, number > 0 && number <= maximum
	default:
		return 0, false
	}
}
