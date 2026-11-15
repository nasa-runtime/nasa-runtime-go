package job

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
)

var ErrIdentifier = errors.New("nadis/job: identifier contract rejected")

// ScheduledRunID 业务作用：为原source与命名空间中的同一逻辑调度因果派生稳定Run身份，不使用本次扫描或观测时间。
// 参数说明：
// - jobName：已经规范的任务名，不在摘要阶段去空白或改变大小写。
// - logicalFireAt：完整int64逻辑毫秒值，只参与身份计算，后续持久时间范围须由运行协议另行核对。
// - triggerType：精确CRON、FIXED_RATE、FIXED_DELAY或MISFIRE，使补偿触发与常规触发保持不同身份。
// 返回：原四字节长度前缀SHA256的前16字节小写hex；非法句柄、名称或触发类型拒绝，不创建Run或证明执行权。
func (k *Keyspace) ScheduledRunID(jobName string, logicalFireAt int64, triggerType string) (string, error) {
	state, err := k.layout()
	if err != nil {
		return "", err
	}
	if !canonicalName(jobName) {
		return "", ErrName
	}
	switch triggerType {
	case "CRON", "FIXED_RATE", "FIXED_DELAY", "MISFIRE":
	default:
		return "", ErrIdentifier
	}
	digest := framedJobDigest(
		state.config.Qualifier,
		state.config.Namespace,
		jobName,
		strconv.FormatInt(logicalFireAt, 10),
		triggerType,
	)
	return hex.EncodeToString(digest[:16]), nil
}

// ManualRunID 业务作用：冻结手工触发的source、任务与请求因果，使网络重试保留同一Run身份。
// 参数说明：
// - jobName：已规范任务名，原source和namespace来自本布局。
// - requestID：调用方稳定的规范请求名，重试时必须保留原值，时间与payload不在身份中。
// 返回：32位小写hex身份；非法输入拒绝，不检验重试payload是否相同、不写入去重记录或自动重放业务。
func (k *Keyspace) ManualRunID(jobName, requestID string) (string, error) {
	state, err := k.layout()
	if err != nil {
		return "", err
	}
	if !canonicalName(jobName) || !canonicalName(requestID) {
		return "", ErrName
	}
	digest := framedJobDigest(
		state.config.Qualifier,
		state.config.Namespace,
		jobName,
		"MANUAL",
		requestID,
	)
	return hex.EncodeToString(digest[:16]), nil
}

// FanoutID 业务作用：把根Run的明确attempt派生为固定Fanout批次，批次重发不重新生成随机身份。
// 参数说明：
// - rootRunID：原Run的32位小写hex身份，只检查格式，不证明记录存在或归属。
// - rootAttempt：完整尝试编号，须为1至2147483647，先核对再按十进制参与摘要。
// 返回：32位小写hex批次身份；越界或非法根身份拒绝，不提交Fanout intent或转移根完成权。
func FanoutID(rootRunID string, rootAttempt int64) (string, error) {
	// 先拒绝协议外attempt，不能先窄化再派生，否则不同尝试可能获得同一批次并混用完成责任。
	if !canonicalRunID(rootRunID) || rootAttempt <= 0 || rootAttempt > 1<<31-1 {
		return "", ErrIdentifier
	}
	digest := framedJobDigest(rootRunID, strconv.FormatInt(rootAttempt, 10))
	return hex.EncodeToString(digest[:16]), nil
}

// ShardRunID 业务作用：为Fanout内固定分片序号生成不随重新分配变化的Run身份，重投不能换成另一逻辑分片。
// 参数说明：
// - fanoutID：原批次的32位小写hex身份。
// - seq：非负int64稳定序号，按完整十进制编码，不经过浮点或窄化转换。
// 返回：32位小写hex身份；格式或负序号拒绝，不验证分片总数、持久整数预算或assignment权威。
func ShardRunID(fanoutID string, seq int64) (string, error) {
	if !canonicalRunID(fanoutID) || seq < 0 {
		return "", ErrIdentifier
	}
	digest := framedJobDigest(fanoutID, strconv.FormatInt(seq, 10))
	return hex.EncodeToString(digest[:16]), nil
}

// WorkerKey 业务作用：生成完整共享Worker摘要供派发路由使用，避免截断摘要让不同能力误共用通道。
// 参数说明：
// - workerName：原规范ASCII能力名，source隔离由外层Keyspace前缀承担，不在此加入额外字段。
// 返回：64位小写hex摘要；名称非法拒绝，不登记能力或核对契约兼容性。
func WorkerKey(workerName string) (string, error) {
	if !canonicalName(workerName) {
		return "", ErrName
	}
	digest := framedJobDigest(workerName)
	return hex.EncodeToString(digest[:]), nil
}

// ExecutionKey 业务作用：为原source内的Fanout分片生成外部业务幂等键，使重新投递和节点变化保留相同业务身份。
// 参数说明：
// - fanoutID：原批次的32位小写hex身份，根attempt变化会形成新的批次。
// - seq：批次内非负稳定序号，不随目标变化或重发计数而变化。
// 返回：原qualifier:namespace:fanoutID:seq文本；非法输入拒绝，不写入外部去重表，也不保证跨根attempt只执行一次。
func (k *Keyspace) ExecutionKey(fanoutID string, seq int64) (string, error) {
	state, err := k.layout()
	if err != nil {
		return "", err
	}
	if !canonicalRunID(fanoutID) || seq < 0 {
		return "", ErrIdentifier
	}
	return state.scope + ":" + fanoutID + ":" + strconv.FormatInt(seq, 10), nil
}

// canonicalRunID 业务作用：只接纳共享128位摘要的完整规范表示，避免大小写或额外分隔符改变批次和分片身份。
// 参数说明：
// - value：候选32位小写hex身份。
// 返回：完整长度与字符集合均成立才true，不尝试补零、截断或改写原值。
func canonicalRunID(value string) bool {
	if len(value) != 32 {
		return false
	}
	for index := range len(value) {
		character := value[index]
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

// framedJobDigest 业务作用：按共享长度前缀逐段计算身份摘要，保留字段边界并避免简单拼接的冒号歧义。
// 参数说明：
// - fields：本包身份入口或有界快照已经完整受检的字段，数量和每段长度受对应声明限制，顺序固定参与协议。
// 返回：SHA256完整32字节，不追加域标签、空字段或其它本地材料，不执行I/O或宿主回调。
func framedJobDigest(fields ...string) [32]byte {
	hash := sha256.New()
	var length [4]byte
	for _, field := range fields {
		// 长度先于本段内容写入，字段中的冒号不能把namespace和任务名压成同一组身份材料。
		binary.BigEndian.PutUint32(length[:], uint32(len(field)))
		_, _ = hash.Write(length[:])
		_, _ = hash.Write([]byte(field))
	}
	var digest [32]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}
