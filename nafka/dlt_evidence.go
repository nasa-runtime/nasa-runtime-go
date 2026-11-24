package nafka

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

var (
	ErrDltReplayConfig = errors.New("Kafka dead-letter replay configuration is invalid")
	ErrDltEvidence     = errors.New("Kafka dead-letter evidence headers are invalid")
)

const (
	MaxDltEvidenceHeaders     = maxEvidenceHeaders
	MaxDltEvidenceHeaderBytes = maxEvidenceHeaderBytes
)

var dltEvidenceNames = [...]string{
	HeaderDeadLetterTopic, HeaderDeadLetterPartition, HeaderDeadLetterOffset,
	HeaderDeadLetterGroup, HeaderDeadLetterReason, HeaderDeadLetterAttempts,
	HeaderDeadLetterSource, HeaderDeadLetterCluster,
}

// DltOrigin 记录可选的原消费源逻辑名称与当时实际物理集群。
type DltOrigin struct {
	SourceID  string
	ClusterID string
}

// Validate 业务作用：确保死信扩展身份具有确定、受限的 UTF-8 表示。
// 参数说明: 无。
// 返回：两字段非空且不含 NUL 时成功。结构校验不给予访问授权。
func (o DltOrigin) Validate() error {
	for _, value := range [...]string{o.SourceID, o.ClusterID} {
		if value == "" || len(value) > 1024 || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
			return ErrDltReplayConfig
		}
	}
	return nil
}

// Attach 业务作用：用已知来源扩展覆盖原消息可能携带的同名身份字段，保留原业务头的顺序及字节。
// 参数说明：
// - headers：已经构造的死信消息头，可含待替换的旧来源身份。
// 返回：保留业务内容且只含一对规范来源字段的新集合。非法身份拒绝。
func (o DltOrigin) Attach(headers []Header) ([]Header, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	result := make([]Header, 0, len(headers)+2)
	for _, header := range headers {
		if equalASCIIFold(header.Name, HeaderDeadLetterSource) || equalASCIIFold(header.Name, HeaderDeadLetterCluster) {
			continue
		}
		result = append(result, Header{
			Name:  header.Name,
			Value: slices.Clone(header.Value),
		})
	}
	result = append(result, Header{
		Name:  HeaderDeadLetterSource,
		Value: []byte(o.SourceID),
	}, Header{
		Name:  HeaderDeadLetterCluster,
		Value: []byte(o.ClusterID),
	})
	return result, nil
}

// ReadDltOrigin 业务作用：解析历史兼容的可选来源扩展，拒绝半份身份与冲突别名。
// 参数说明：
// - headers：原始完整 Kafka 消息头。
// 返回：未声明扩展时返回 nil。只有两个规范字段全部存在且确定时返回来源。
func ReadDltOrigin(headers []Header) (*DltOrigin, error) {
	values, err := dltHeaderValues(headers, HeaderDeadLetterSource, HeaderDeadLetterCluster)
	if err != nil {
		return nil, err
	}
	return decodeDltOrigin(values)
}

// DltEvidence 描述失败时报告的原坐标和当时的业务消费身份。
type DltEvidence struct {
	OriginTopic      string
	OriginPartition  int32
	OriginOffset     int64
	OriginGroup      string
	Reason           string
	DeliveryAttempts uint32
	Origin           *DltOrigin
}

// Validate 业务作用：在使用已声明的来源字段前核对坐标、文本及原始失败次数。
// 参数说明: 无。
// 返回：原失败事实具有合法且有界的表示时成功，实际来源可信性由部署写权限和读取计划约束。
func (e DltEvidence) Validate() error {
	if e.Origin != nil {
		if err := e.Origin.Validate(); err != nil {
			return err
		}
	}
	if !kafkaIdentity(e.OriginTopic, 249) || e.OriginPartition < 0 || e.OriginOffset < 0 ||
		len(e.OriginGroup) == 0 || len(e.OriginGroup) > 1024 || !utf8.ValidString(e.OriginGroup) ||
		len(e.Reason) > 1024 || !utf8.ValidString(e.Reason) || e.DeliveryAttempts == 0 {
		return ErrDltReplayConfig
	}
	return nil
}

// ReadDltEvidence 业务作用：在回投入口区分普通记录、历史完整死信与不可信的局部来源。
// 参数说明：
// - headers：保留重复项、空值与原顺序的 Kafka 消息头。
// 返回：没有死信字段时返回 nil。只允许六个完整来源字段及可选身份对；格式冲突或超限时拒绝。
func ReadDltEvidence(headers []Header) (*DltEvidence, error) {
	values, err := dltHeaderValues(headers, dltEvidenceNames[:]...)
	if err != nil || len(values) == 0 {
		return nil, err
	}
	origin, err := decodeDltOrigin(values)
	if err != nil {
		return nil, err
	}
	required := len(dltEvidenceNames) - 2
	if origin != nil {
		required += 2
	}
	if len(values) != required {
		return nil, ErrDltEvidence
	}
	current, err := dltHeaderValues(headers, HeaderDeliveryAttempt)
	if err != nil {
		return nil, err
	}
	// 当前投递次数可能已被新 owner 改写，回投证据永远以原失败专用字段为准。
	if attempt, present := current[HeaderDeliveryAttempt]; present {
		if _, valid := dltDecimal(attempt, 32, false); !valid {
			return nil, ErrDltEvidence
		}
	}
	partition, hasPartition := dltDecimal(values[HeaderDeadLetterPartition], 31, true)
	offset, hasOffset := dltDecimal(values[HeaderDeadLetterOffset], 63, true)
	attempts, hasAttempts := dltDecimal(values[HeaderDeadLetterAttempts], 32, false)
	if !hasPartition || !hasOffset || !hasAttempts || values[HeaderDeadLetterReason] == nil {
		return nil, ErrDltEvidence
	}
	evidence := &DltEvidence{
		OriginTopic:      string(values[HeaderDeadLetterTopic]),
		OriginPartition:  int32(partition),
		OriginOffset:     int64(offset),
		OriginGroup:      string(values[HeaderDeadLetterGroup]),
		Reason:           string(values[HeaderDeadLetterReason]),
		DeliveryAttempts: uint32(attempts),
		Origin:           origin,
	}
	if err := evidence.Validate(); err != nil {
		return nil, ErrDltEvidence
	}
	return evidence, nil
}

// decodeDltOrigin 业务作用：从同一份规范消息头恢复成对发布的来源扩展。
// 参数说明：
// - values：已核对头名、重复项和 null 的来源字段。
// 返回：历史记录可以完全省略扩展，只提供源名或集群均拒绝。
func decodeDltOrigin(values map[string][]byte) (*DltOrigin, error) {
	source := values[HeaderDeadLetterSource]
	cluster := values[HeaderDeadLetterCluster]
	if source == nil && cluster == nil {
		return nil, nil
	}
	origin := &DltOrigin{
		SourceID:  string(source),
		ClusterID: string(cluster),
	}
	if err := origin.Validate(); err != nil {
		return nil, ErrDltEvidence
	}
	return origin, nil
}

// dltHeaderValues 业务作用：拒绝大小写别名替换原身份，并为每个证据字段保留唯一原值。
// 参数说明：
// - headers：实际完整 Kafka 消息头。
// - names：本次读取要求识别的规范头名。
// 返回：有效的原始字段映射。超限、重复、null 或别名均拒绝。
func dltHeaderValues(headers []Header, names ...string) (map[string][]byte, error) {
	if !validEvidenceHeaders(headers) {
		return nil, ErrDltEvidence
	}
	values := make(map[string][]byte, len(names))
	for _, header := range headers {
		for _, name := range names {
			if !equalASCIIFold(header.Name, name) {
				continue
			}
			if header.Name != name || header.Value == nil || values[name] != nil {
				return nil, ErrDltEvidence
			}
			values[name] = header.Value
			break
		}
	}
	return values, nil
}

// dltDecimal 业务作用：将死信头里的原始数字限制为唯一 ASCII 十进制表示及物理边界。
// 参数说明：
// - value：实际头部原字节。
// - bits：允许的非负整数位宽，用于对应原字段的共同上限。
// - allowZero：原字段是否允许零。
// 返回：合法数值时为 true，非法字符、溢出、前导零或未经允许的零拒绝。
func dltDecimal(value []byte, bits int, allowZero bool) (uint64, bool) {
	if len(value) == 0 || len(value) > 19 {
		return 0, false
	}
	text := string(value)
	number, err := strconv.ParseUint(text, 10, bits)
	return number, err == nil && (allowZero || number != 0) && strconv.FormatUint(number, 10) == text
}
