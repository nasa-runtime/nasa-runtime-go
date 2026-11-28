package nafka

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"os"
	"sync"
	"unicode"
	"unicode/utf8"
)

const (
	kafkaBroadcastGroupPrefix = "nasa-kafka-broadcast-"
	kafkaBroadcastInstanceEnv = "NASA_KAFKA_BROADCAST_INSTANCE_ID"
)

var kafkaProcessBroadcastInstance = sync.OnceValue(rand.Text)

// ConsumerBroadcastConfig 声明独立广播消费组的业务作用域与稳定实例身份。
type ConsumerBroadcastConfig struct {
	Scope string
	// InstanceID 省略时先读取实例环境声明，未配置该环境变量时使用进程级身份。
	InstanceID string
}

// ResolvedGroup 业务作用：将命名或广播配置解析为唯一可交付给 Kafka 的确切组名。
// 参数说明: 无。
// 返回：独立的原始命名或派生组名，缺失组、两种方式同时声明或身份无效时返回 ErrConfig。
func (c ConsumerConfig) ResolvedGroup() (string, error) {
	if c.Broadcast == nil {
		if err := ValidateConsumerGroup(c.Group); err != nil {
			return "", err
		}
		return c.Group, nil
	}
	if c.Group != "" {
		// 拒绝同时指定两个实际组，避免重开时读取另一组的持久提交位置。
		return "", ErrConfig
	}
	instance := c.Broadcast.InstanceID
	if instance == "" {
		explicit, configured := os.LookupEnv(kafkaBroadcastInstanceEnv)
		if configured {
			// 已声明但无效的环境身份由共同编码拒绝，避免悄悄切换到另一份 offset 历史。
			instance = explicit
		} else {
			instance = kafkaProcessBroadcastInstance()
		}
	}
	return BroadcastGroup(c.Broadcast.Scope, instance)
}

// BroadcastGroup 业务作用：以明确业务作用域和实例身份派生稳定的 Kafka 广播消费组。
// 参数说明：
// - scope：实际业务广播作用域，保留有效 UTF-8 原文。
// - instanceID：需要独立消费并接续自身位点的稳定实例身份。
// 返回：至多 255 字节的 ASCII 组名。短身份以十六进制保留原字节，长身份使用带长度边界的 SHA-256。
func BroadcastGroup(scope, instanceID string) (string, error) {
	if !validBroadcastGroupComponent(scope) || !validBroadcastGroupComponent(instanceID) {
		return "", ErrConfig
	}
	if len(kafkaBroadcastGroupPrefix)+2+2*(len(scope)+len(instanceID)) <= 255 {
		return kafkaBroadcastGroupPrefix + "b" + hex.EncodeToString([]byte(scope)) + "." + hex.EncodeToString([]byte(instanceID)), nil
	}
	const domain = "nasa.kafka.broadcast\x00"
	input := make([]byte, 0, len(domain)+8+len(scope)+len(instanceID))
	input = append(input, domain...)
	// 两段长度参与摘要，防止相同拼接字节在不同作用域及实例边界下得到同一组。
	input = binary.BigEndian.AppendUint32(input, uint32(len(scope)))
	input = append(input, scope...)
	input = binary.BigEndian.AppendUint32(input, uint32(len(instanceID)))
	input = append(input, instanceID...)
	digest := sha256.Sum256(input)
	return kafkaBroadcastGroupPrefix + "h" + hex.EncodeToString(digest[:]), nil
}

// validBroadcastGroupComponent 业务作用：确认原始身份可在共同字节编码中稳定表示。
// 参数说明：
// - value：原始作用域或实例身份。
// 返回：1 到 4096 UTF-8 字节且无控制字符、无首尾 ASCII 空格时为真。
func validBroadcastGroupComponent(value string) bool {
	if len(value) == 0 || len(value) > 4096 || !utf8.ValidString(value) || value[0] == ' ' || value[len(value)-1] == ' ' {
		return false
	}
	for _, char := range value {
		if unicode.IsControl(char) {
			return false
		}
	}
	return true
}
