package job

import (
	"encoding/json"
	"log/slog"
	"strings"
)

type ExecutorMember struct {
	NodeIdentity         string `json:"nodeIdentity"`
	ExecutorID           string `json:"executorId"`
	StartupID            string `json:"startupId"`
	ApplicationName      string `json:"applicationName"`
	Runtime              string `json:"runtime"`
	ImplementationDigest string `json:"implementationDigest"`
	HeartbeatRevision    int64  `json:"heartbeatRevision"`
}

type ClusterSnapshotDescription struct {
	SnapshotID     string           `json:"snapshotId"`
	WorkerName     string           `json:"workerName"`
	SelectedAt     int64            `json:"selectedAt"`
	Members        []ExecutorMember `json:"members"`
	SnapshotDigest string           `json:"snapshotDigest"`
}

type ClusterSnapshot struct {
	state *clusterSnapshotState
}

type clusterSnapshotState struct {
	keyspace    *keyspaceState
	config      RuntimeConfig
	declaration *executorDeclarationState
	codec       WireCodec
	description ClusterSnapshotDescription
	wireJSON    []byte
}

// Description 业务作用：显式交付原子选择时刻和不可变成员观察副本，改写结果不能改变后续快照身份或线字节。
// 参数说明: 无。
// 返回：独立成员切片；空句柄拒绝。该历史观察不证明当前成员仍存活，也不授予Handler执行权或Fanout根创建权。
func (s *ClusterSnapshot) Description() (ClusterSnapshotDescription, error) {
	if s == nil || s.state == nil {
		return ClusterSnapshotDescription{}, ErrFanoutSnapshotInput
	}
	result := s.state.description
	result.Members = append(make([]ExecutorMember, 0, len(result.Members)), result.Members...)
	return result, nil
}

// WireJSON 业务作用：交付共同字段顺序和camelCase名称的冻结紧凑JSON，作为Fanout快照载荷的原始字节。
// 参数说明: 无。
// 返回：独立字节副本，空成员保留JSON数组；不自动Base64、不写入根记录，空句柄拒绝。
func (s *ClusterSnapshot) WireJSON() ([]byte, error) {
	if s == nil || s.state == nil {
		return nil, ErrFanoutSnapshotInput
	}
	return append([]byte(nil), s.state.wireJSON...), nil
}

// parseClusterSnapshot 业务作用：整体复验原始成员和排序唯一性后派生原快照摘要，任意非法字段不能变成部分可用目标集。
// 参数说明：
// - raw：脚本真实回复，不执行任意对象方法。
// - plan：本次冻结来源、合同、codec与候选预算。
// 返回：完整不可变快照或封闭拒绝；未知形状及不成立的身份、时刻、修订整体Unknown，不交付部分成员。
func parseClusterSnapshot(raw any, plan fanoutSnapshotPlan) (*ClusterSnapshot, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) < 1 || len(fields) > 2+7*plan.limit {
		return nil, ErrFanoutSnapshotUnknown
	}
	name, ok := fields[0].(string)
	if !ok {
		return nil, ErrFanoutSnapshotUnknown
	}
	if name != "OK" {
		if len(fields) != 1 {
			return nil, ErrFanoutSnapshotUnknown
		}
		switch name {
		case "CONTRACT_MISMATCH":
			return nil, ErrFanoutSnapshotContract
		case "STORAGE_MISMATCH":
			return nil, ErrFanoutSnapshotStorage
		case "CLOCK_MISMATCH":
			return nil, ErrFanoutSnapshotClock
		case "CANDIDATE_LIMIT":
			return nil, ErrFanoutSnapshotLimit
		case "AMBIGUOUS_NODE":
			return nil, ErrFanoutSnapshotAmbiguous
		}
		return nil, ErrFanoutSnapshotUnknown
	}
	if len(fields) < 2 || (len(fields)-2)%7 != 0 {
		return nil, ErrFanoutSnapshotUnknown
	}
	now, err := executorHeartbeatInteger(fields[1])
	if err != nil {
		return nil, ErrFanoutSnapshotUnknown
	}
	description := ClusterSnapshotDescription{
		WorkerName: plan.declaration.description.WorkerName,
		SelectedAt: now,
		Members:    make([]ExecutorMember, 0, (len(fields)-2)/7),
	}
	projection := make([]SnapshotDigestMember, 0, cap(description.Members))
	for index := 2; index < len(fields); index += 7 {
		var values [6]string
		for part := range values {
			value, ok := fields[index+part].(string)
			if !ok {
				return nil, ErrFanoutSnapshotUnknown
			}
			values[part] = value
		}
		revision, err := executorHeartbeatInteger(fields[index+6])
		if err != nil || !canonicalNameWithin(values[0], MaxNodeIdentityBytes) || !canonicalNameWithin(values[1], MaxExecutorIdentityBytes) || !canonicalName(values[2]) || !canonicalName(values[3]) || !canonicalName(values[4]) || !snapshotDigestText(values[5]) {
			return nil, ErrFanoutSnapshotUnknown
		}
		if values[1] != values[0]+":"+values[2] || !strings.HasPrefix(values[0], values[3]+":") || !canonicalName(strings.TrimPrefix(values[0], values[3]+":")) {
			return nil, ErrFanoutSnapshotUnknown
		}
		if len(description.Members) > 0 && values[0] <= description.Members[len(description.Members)-1].NodeIdentity {
			return nil, ErrFanoutSnapshotUnknown
		}
		description.Members = append(description.Members, ExecutorMember{
			NodeIdentity:         values[0],
			ExecutorID:           values[1],
			StartupID:            values[2],
			ApplicationName:      values[3],
			Runtime:              values[4],
			ImplementationDigest: values[5],
			HeartbeatRevision:    revision,
		})
		projection = append(projection, SnapshotDigestMember{
			NodeIdentity:      values[0],
			ExecutorID:        values[1],
			HeartbeatRevision: revision,
		})
	}
	digest, err := (&Keyspace{
		state: plan.profile.layout.keyspace,
	}).SnapshotDigest(description.WorkerName, now, projection)
	if err != nil {
		return nil, ErrFanoutSnapshotUnknown
	}
	description.SnapshotDigest, description.SnapshotID = digest, digest[:32]
	// 所有字符串已限定为原ASCII身份、摘要及观测标记，标准JSON不会改变跨实现字符串字节。
	wire, err := json.Marshal(description)
	if err != nil {
		return nil, ErrFanoutSnapshotUnknown
	}
	return &ClusterSnapshot{
		state: &clusterSnapshotState{
			keyspace:    plan.profile.layout.keyspace,
			config:      plan.profile.description.Config,
			declaration: plan.declaration,
			codec:       plan.codec,
			description: description,
			wireJSON:    wire,
		},
	}, nil
}

// snapshotDigestText 业务作用：限定成员实现观测摘要的共同SHA256文本形状，不将其用作兼容或授权依据。
// 参数说明：
// - text：脚本返回的一个成员实现摘要。
// 返回：恰好64位小写十六进制时true，不接受截断、空值或其它材料。
func snapshotDigestText(text string) bool {
	if len(text) != 64 {
		return false
	}
	for index := range len(text) {
		value := text[index]
		if !(value >= '0' && value <= '9' || value >= 'a' && value <= 'f') {
			return false
		}
	}
	return true
}

// String 业务作用：默认格式化不自动展开快照成员、身份、时刻或摘要。
// 参数说明: 无。
// 返回：固定类别摘要。
func (s ClusterSnapshot) String() string {
	return "job.ClusterSnapshot"
}

// GoString 业务作用：详细格式化仍保持快照正文私有，要求显式读取观察结果。
// 参数说明: 无。
// 返回：固定类别摘要。
func (s ClusterSnapshot) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构日志不隐式记录成员集合或载荷正文。
// 参数说明: 无。
// 返回：固定字符串属性。
func (s ClusterSnapshot) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
