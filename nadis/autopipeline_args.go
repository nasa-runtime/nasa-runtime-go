package nadis

import (
	"encoding"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// freezeAutoPipelineArgs 业务作用：在取得队列位置以前冻结实际发送的命令字节，并验证共享连接约束。
// 参数说明：
// - args：调用者提供的原始 Redis 参数，第一个值须为命令名。
// - maximum：单条命令的参数总字节限制，非正数表示未配置。
// 返回：独立可发送参数与精确参数字节；不允许在共享连接上执行的操作或编码失败均未接纳。
func freezeAutoPipelineArgs(args []any, maximum int) ([]any, int, error) {
	if len(args) == 0 {
		return nil, 0, newErr(KindConfig, "缺少微批命令")
	}
	name, ok := args[0].(string)
	if !ok || name == "" {
		return nil, 0, newErr(KindConfig, "微批命令名无效")
	}
	if maximum <= 0 {
		maximum = math.MaxInt
	}
	frozen := make([]any, len(args))
	total := 0
	for index, arg := range args {
		value, err := freezeAutoPipelineArg(arg)
		if err != nil {
			return nil, 0, err
		}
		if len(value) > maximum-total {
			return nil, 0, newErr(KindConfig, "命令参数超过微批容量")
		}
		total += len(value)
		frozen[index] = value
	}
	if reason := rejectAutoPipelineArgs(strings.ToUpper(name), frozen[1:]); reason != "" {
		return nil, 0, newErr(KindConfig, "%s", reason)
	}
	return frozen, total, nil
}

// freezeAutoPipelineArg 业务作用：把 SDK 支持的参数固定为原 Redis 字节，不把调用者的缓冲区或指针留在队列。
// 参数说明：
// - arg：待编码的一个原值，同步读取期间宿主须保持其可用。
// 返回：可直接发送的不可变字节字符串。无效数据或业务序列化失败发生在入队以前。
func freezeAutoPipelineArg(arg any) (string, error) {
	switch value := arg.(type) {
	case nil:
		return "", nil
	case []byte:
		return string(value), nil
	case net.IP:
		return string(value), nil
	case time.Time:
		return value.Format(time.RFC3339Nano), nil
	case *time.Time:
		if value == nil {
			zero := time.Time{}
			return zero.Format(time.RFC3339Nano), nil
		}
		return value.Format(time.RFC3339Nano), nil
	case *uint8:
		if value == nil {
			return "", nil
		}
		return strconv.FormatUint(uint64(*value), 10), nil
	case encoding.BinaryMarshaler:
		data, err := value.MarshalBinary()
		if err != nil {
			return "", &NedisError{
				Kind:    KindConfig,
				Msg:     "微批命令参数编码失败",
				Wrapped: err,
			}
		}
		return string(data), nil
	}
	value := reflect.ValueOf(arg)
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			value = reflect.Zero(value.Type().Elem())
		} else {
			value = value.Elem()
		}
	}
	switch value.Kind() {
	case reflect.String:
		return value.String(), nil
	case reflect.Bool:
		if value.Bool() {
			return "1", nil
		}
		return "0", nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(value.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(value.Uint(), 10), nil
	case reflect.Float32, reflect.Float64:
		return strconv.FormatFloat(value.Float(), 'f', -1, 64), nil
	default:
		return "", newErr(KindConfig, "微批命令参数类型无效")
	}
}

// rejectAutoPipelineArgs 业务作用：禁止阻塞或改变共享物理连接、事务和路由状态的命令进入自动微批。
// 参数说明：
// - name：已规范化为大写的原命令名。
// - args：已冻结为字符串的命令参数，从第一个参数开始。
// 返回：固定拒绝原因；空串表示共享通道可以交付给 Redis 参数校验。
func rejectAutoPipelineArgs(name string, args []any) string {
	switch name {
	case "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "SELECT", "AUTH", "HELLO", "QUIT", "CLIENT",
		"READONLY", "READWRITE", "ASKING", "SYNC", "PSYNC", "REPLCONF":
		return "连接状态命令需要独立连接"
	case "BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BLMPOP", "BZPOPMIN", "BZPOPMAX", "BZMPOP", "WAIT", "WAITAOF":
		return "阻塞命令需要独立执行"
	case "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE", "MONITOR":
		return "订阅和监视需要独立连接"
	case "SCRIPT", "FUNCTION", "FLUSHALL", "FLUSHDB", "SHUTDOWN", "FAILOVER", "SWAPDB", "RESET", "ACL",
		"CONFIG", "MODULE", "CLUSTER", "REPLICAOF", "SLAVEOF", "DEBUG", "SAVE", "BGSAVE", "BGREWRITEAOF", "MIGRATE":
		return "管理命令需要明确的目标入口"
	case "XREADGROUP":
		if len(args) < 3 || !strings.EqualFold(args[0].(string), "GROUP") {
			return "分组读取缺少完整组身份"
		}
		_, reason := autoPipelineStreamKey(args[3:], true)
		return reason
	case "XREAD":
		_, reason := autoPipelineStreamKey(args, false)
		return reason
	default:
		return ""
	}
}

// autoPipelineStreamKey 业务作用：只按 Stream 选项语法识别阻塞并定位首键，避免将业务键或组身份当成控制参数。
// 参数说明：
// - args：跳过 XREADGROUP 的组身份后，本次读取的原选项及 STREAMS 参数。
// - grouped：是否支持 NOACK。
// 返回：非阻塞选项完整时返回首键位置，超出索引范围由 Redis 判断；其它情况报告拒绝理由。
func autoPipelineStreamKey(args []any, grouped bool) (int, string) {
	for index := 0; index < len(args); index++ {
		switch strings.ToUpper(args[index].(string)) {
		case "STREAMS":
			return index + 1, ""
		case "BLOCK":
			return 0, "阻塞 Stream 读取需要独立连接"
		case "COUNT", "MAXCOUNT", "MAXSIZE":
			index++
			if index == len(args) {
				return 0, "Stream 读取缺少选项值"
			}
		case "NOACK":
			if !grouped {
				return 0, "无法确认 Stream 读取选项"
			}
		default:
			return 0, "无法确认 Stream 读取选项"
		}
	}
	return 0, "Stream 读取缺少键参数"
}
