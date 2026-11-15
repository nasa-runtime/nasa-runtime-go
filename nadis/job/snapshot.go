package job

import (
	"encoding/hex"
	"strconv"
)

const (
	MaxSnapshotMembers       = 1024
	MaxNodeIdentityBytes     = 2*MaxNameBytes + 1
	MaxExecutorIdentityBytes = 3*MaxNameBytes + 2
)

// SnapshotDigestMember只投影共享摘要所需的三项身份材料，不表示完整执行器记录或存活证明。
type SnapshotDigestMember struct {
	NodeIdentity      string
	ExecutorID        string
	HeartbeatRevision int64
}

// SnapshotDigest 业务作用：按原source与有序成员的独立字段派生完整能力快照摘要，避免冒号拼接或复合名称截断改变Fanout身份。
// 参数说明：
// - workerName：已经规范的原Worker能力名，不在摘要阶段改变身份。
// - selectedAt：原权威选择时刻的完整int64毫秒值；本入口不验证时钟、来源资格或预算。
// - members：最多MaxSnapshotMembers的稳定投影，NodeIdentity须严格升序唯一；节点最多257字节，执行器最多386字节，保留完整int64心跳修订。
// 返回：64字符小写hex摘要，原snapshotId为其前32字符；非法或无序输入拒绝且无部分产物，空集合只形成摘要、不证明存在兼容执行器。
func (k *Keyspace) SnapshotDigest(workerName string, selectedAt int64, members []SnapshotDigestMember) (string, error) {
	state, err := k.layout()
	if err != nil {
		return "", err
	}
	if !canonicalName(workerName) {
		return "", ErrName
	}
	// 在创建字段表之前限制成员数，任意输入集合不能扩大快照摘要的内存与哈希工作。
	if len(members) > MaxSnapshotMembers {
		return "", ErrIdentifier
	}
	fields := make([]string, 0, 4+3*len(members))
	fields = append(fields,
		state.config.Qualifier,
		state.config.Namespace,
		workerName,
		strconv.FormatInt(selectedAt, 10),
	)
	var previous string
	for index, member := range members {
		if !canonicalNameWithin(member.NodeIdentity, MaxNodeIdentityBytes) || !canonicalNameWithin(member.ExecutorID, MaxExecutorIdentityBytes) {
			return "", ErrIdentifier
		}
		// 不能在摘要阶段偷偷排序：原顺序同时决定分片序号和目标，重复节点也不能占据两个稳定位置。
		if index != 0 && member.NodeIdentity <= previous {
			return "", ErrIdentifier
		}
		fields = append(fields,
			member.NodeIdentity,
			member.ExecutorID,
			strconv.FormatInt(member.HeartbeatRevision, 10),
		)
		previous = member.NodeIdentity
	}
	digest := framedJobDigest(fields...)
	return hex.EncodeToString(digest[:]), nil
}
