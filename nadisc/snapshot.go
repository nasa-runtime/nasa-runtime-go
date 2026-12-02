package nadisc

import (
	"maps"
	"math"
	"net"
	"net/netip"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"weak"
)

// Instance 保存协议中立的实例身份、最新地址和流量属性。
type Instance struct {
	ID       string
	Host     string
	Port     uint16
	Healthy  bool
	Enabled  bool
	Weight   float64
	Metadata map[string]string
}

type memberRecord struct {
	instance Instance
}

type snapshotData struct {
	members    map[string]*memberRecord
	ordered    []*memberRecord
	observedAt time.Time
	evidence   EvidenceKind
	bytes      int
	retention  weak.Pointer[snapshotRetention]
}

// Snapshot 交付原观察事实。调用方保留旧快照只能观察，其发送资格由原观察实时裁决。
type Snapshot struct {
	owner      *Observation
	data       *snapshotData
	retention  *snapshotRetention
	revision   uint64
	Scope      Scope
	Generation uint64
	Sequence   uint64
	ObservedAt time.Time
	ValidUntil time.Time
	Evidence   EvidenceKind
}

// Candidate 绑定原观察槽中的原实例事实，无法通过相同地址或强制构造获得。
type Candidate struct {
	owner     *Observation
	record    *memberRecord
	retention *snapshotRetention
}

// Instances 业务作用：交付一次完整观察中的实例诊断和逻辑选择材料。
// 参数说明: 无。
// 返回：调用者拥有的独立集合，包括被禁用的成员。未取得有效快照时返回 nil。
func (s Snapshot) Instances() []Instance {
	if s.data == nil {
		return nil
	}
	result := make([]Instance, 0, len(s.data.ordered))
	for _, member := range s.data.ordered {
		instance := member.instance
		instance.Metadata = maps.Clone(instance.Metadata)
		result = append(result, instance)
	}
	runtime.KeepAlive(s.retention)
	return result
}

// Candidate 业务作用：为本次快照中健康、启用且正权重的原成员绑定发送前复验凭据。
// 参数说明：
// - id：后端在本服务中的稳定实例标识。
// 返回：有合格成员时返回原候选。已失效的快照无法绕过 SubmitIfCurrent。
func (s Snapshot) Candidate(id string) (Candidate, bool) {
	if s.data == nil {
		return Candidate{}, false
	}
	record, present := s.data.members[id]
	if !present || !record.instance.Healthy || !record.instance.Enabled || record.instance.Weight <= 0 {
		return Candidate{}, false
	}
	return Candidate{
		owner:     s.owner,
		record:    record,
		retention: s.retention,
	}, true
}

// Instance 业务作用：给业务协议从选定候选中读取确切物理地址和元数据。
// 参数说明: 无。
// 返回：可独立修改的原事实副本。零值凭据返回 false，取得数据不授予传输资格。
func (c Candidate) Instance() (Instance, bool) {
	if c.record == nil {
		return Instance{}, false
	}
	result := c.record.instance
	result.Metadata = maps.Clone(result.Metadata)
	runtime.KeepAlive(c.retention)
	return result, true
}

// freezeMembers 业务作用：在发布前有限验证并复制完整实例集合，避免范围错误、共享可变字典和重复地址进入路由。
// 参数说明：
// - instances：调用者提供的完整服务集合，函数返回前不得并发修改。
// - policy：单份证据的容量和数据预算。
// 返回：输入合法时交付同一内部目录及顺序，任一行越界时不生成证据。
func freezeMembers(instances []Instance, policy Policy) (*snapshotData, error) {
	if len(instances) > policy.MaxInstances {
		return nil, ErrEvidence
	}
	data := &snapshotData{
		members: make(map[string]*memberRecord, len(instances)),
		ordered: make([]*memberRecord, 0, len(instances)),
	}
	addresses := make(map[string]struct{}, len(instances))
	remaining := policy.MaxBytes
	for _, instance := range instances {
		host, ok := CanonicalHost(instance.Host)
		if !ok || !validIdentity(instance.ID, 512) || instance.Port == 0 || instance.Weight < 0 || math.IsNaN(instance.Weight) || math.IsInf(instance.Weight, 0) {
			return nil, ErrEvidence
		}
		instance.Host = host
		address := net.JoinHostPort(host, strconv.Itoa(int(instance.Port)))
		if _, duplicate := addresses[address]; duplicate || data.members[instance.ID] != nil {
			return nil, ErrEvidence
		}
		remaining -= len(instance.ID) + len(address) + 16
		if remaining < 0 || len(instance.Metadata) > 128 {
			return nil, ErrEvidence
		}
		for key, value := range instance.Metadata {
			if !validIdentity(key, 512) || len(value) > remaining || len(key) > remaining-len(value) || !utf8.ValidString(value) {
				return nil, ErrEvidence
			}
			remaining -= len(key) + len(value)
		}
		instance.Metadata = maps.Clone(instance.Metadata)
		addresses[address] = struct{}{}
		record := &memberRecord{instance: instance}
		data.members[instance.ID] = record
		data.ordered = append(data.ordered, record)
	}
	data.bytes = policy.MaxBytes - remaining
	return data, nil
}

// CanonicalHost 业务作用：生成服务内唯一物理主机身份，避免大小写及地址别名绕过重复检查。
// 参数说明：
// - value：后端提供的单个 DNS 主机名或 IP。
// 返回：规范 DNS 或 IP 以及是否有效。通配、组播、区域标识或无效标签拒绝，不解析 DNS。
func CanonicalHost(value string) (string, bool) {
	if value == "" || len(value) > 254 {
		return "", false
	}
	if ip, err := netip.ParseAddr(value); err == nil {
		ip = ip.Unmap()
		if ip.Zone() != "" || ip.IsUnspecified() || ip.IsMulticast() {
			return "", false
		}
		return ip.String(), true
	}
	host := strings.TrimSuffix(value, ".")
	for label := range strings.SplitSeq(host, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", false
		}
		for i := 0; i < len(label); i++ {
			ch := label[i]
			if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-') {
				return "", false
			}
		}
	}
	return strings.ToLower(host), true
}

// reuseMembers 业务作用：在同代有效证据中保留事实未变的原成员，避免其它实例更新或等值回查触发无效撤权。
// 参数说明：
// - current：仍有效、证据等级相同的上一份目录。
// 返回：新目录中的完全等价成员继续使用原凭据，变化成员使用新的权限身份。
func (d *snapshotData) reuseMembers(current *snapshotData) {
	for i, member := range d.ordered {
		old := current.members[member.instance.ID]
		if old == nil {
			continue
		}
		a, b := old.instance, member.instance
		if a.Host == b.Host && a.Port == b.Port && a.Healthy == b.Healthy && a.Enabled == b.Enabled &&
			a.Weight == b.Weight && maps.Equal(a.Metadata, b.Metadata) {
			d.members[b.ID], d.ordered[i] = old, old
		}
	}
}
