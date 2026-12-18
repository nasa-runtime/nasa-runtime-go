package job

import (
	"context"
	"net"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

type capabilityMaster struct {
	id      string
	address string
	slot    int
}

type capabilityTopology struct {
	owners  [16384]string
	masters map[string]capabilityMaster
}

// probeClusterCommandInfo 业务作用：顺序探测有限主节点并核对实际节点身份，禁止用路由缓存或部分成功替代整个Cluster的观察覆盖。
// 参数说明：
// - ctx：原来源的同一探测期限，取消后不继续开启节点请求。
// - client：原标准ClusterClient，节点客户端继续借用其受管工厂，不另建连接或关闭客户端。
// - names：冻结模式所需的完整十二命令。
// 返回：探测前后目录及每个主节点证据都完整时交付排序ID；缺席、角色变化、目录变化或读失败固定拒绝，无部分材料。
func probeClusterCommandInfo(ctx context.Context, client *redis.ClusterClient, names []string) ([]string, error) {
	rows, err := client.ClusterSlots(ctx).Result()
	if err != nil {
		return nil, capabilityReadUnavailable(ctx)
	}
	before, err := parseCapabilityTopology(rows)
	if err != nil {
		return nil, err
	}
	selectors, err := capabilityRouteSelectors(ctx, before)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(before.masters))
	for id := range before.masters {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := layoutCallContext(ctx); err != nil {
			return nil, err
		}
		master := before.masters[id]
		// 选择字符串只用于客户端纯路由，不读取或写入该key；实际MYID与ROLE必须另行复验。
		node, err := client.MasterForKey(ctx, selectors[master.slot])
		if err != nil || node == nil {
			return nil, capabilityReadUnavailable(ctx)
		}
		actualID, err := node.ClusterMyID(ctx).Result()
		if err != nil {
			return nil, capabilityReadUnavailable(ctx)
		}
		if actualID != id {
			return nil, ErrCapabilitiesTopology
		}
		if err := probeMasterRole(ctx, node, false); err != nil {
			return nil, err
		}
		if err := probeCommandInfo(ctx, node, names); err != nil {
			return nil, err
		}
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	rows, err = client.ClusterSlots(ctx).Result()
	if err != nil {
		return nil, capabilityReadUnavailable(ctx)
	}
	after, err := parseCapabilityTopology(rows)
	if err != nil {
		return nil, err
	}
	// 任何slot所有者或主节点地址变化都使本次覆盖窗口不成立，不隐式重跑或沿用旧成功。
	if before.owners != after.owners || len(before.masters) != len(after.masters) {
		return nil, ErrCapabilitiesTopology
	}
	for id, master := range before.masters {
		if current, ok := after.masters[id]; !ok || current.address != master.address {
			return nil, ErrCapabilitiesTopology
		}
	}
	return ids, nil
}

// probeMasterRole 业务作用：在同一探测期限内核对实际借用端点为主角色，命令表存在不能替代主角色证据。
// 参数说明：
// - ctx：本次原探测的有界期限。
// - client：原端点或原Cluster管理的借用主节点客户端，不创建新连接所有者。
// - standalone：单端点允许 ROLE 省略复制偏移的主节点回复，Cluster 目录仍要求完整形状。
// 返回：完整主角色时nil，读取或角色证据不成立固定拒绝；取消不继续形成部分启动材料。
func probeMasterRole(ctx context.Context, client *redis.Client, standalone bool) error {
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	raw, err := client.Do(ctx, "ROLE").Result()
	if err != nil || ctx.Err() != nil {
		return capabilityReadUnavailable(ctx)
	}
	if !capabilityMasterRole(raw, standalone) {
		return ErrCapabilitiesTopology
	}
	return nil
}

// parseCapabilityTopology 业务作用：将有限CLUSTER SLOTS目录规范为完整slot所有权，防止缺段、重叠、未知身份或无界主节点形成启动证据。
// 参数说明：
// - rows：真实服务器返回的slot目录，不以宿主路由回调内容替代。
// 返回：16384个slot全部且只被覆盖一次、最多64主节点的规范目录；非法证据固定拒绝，不交付部分目录。
func parseCapabilityTopology(rows []redis.ClusterSlot) (*capabilityTopology, error) {
	if len(rows) == 0 || len(rows) > 16384 {
		return nil, ErrCapabilitiesTopology
	}
	result := &capabilityTopology{
		masters: make(map[string]capabilityMaster),
	}
	covered := 0
	for _, row := range rows {
		if row.Start < 0 || row.End < row.Start || row.End >= 16384 || len(row.Nodes) == 0 || len(row.Nodes) > MaxCapabilityMasters+1 {
			return nil, ErrCapabilitiesTopology
		}
		primary := row.Nodes[0]
		if !capabilityNodeID(primary.ID) || !capabilityNodeAddress(primary.Addr) {
			return nil, ErrCapabilitiesTopology
		}
		master, exists := result.masters[primary.ID]
		if !exists {
			if len(result.masters) == MaxCapabilityMasters {
				return nil, ErrCapabilitiesTopology
			}
			master = capabilityMaster{
				id:      strings.Clone(primary.ID),
				address: strings.Clone(primary.Addr),
				slot:    row.Start,
			}
		} else if master.address != primary.Addr {
			return nil, ErrCapabilitiesTopology
		}
		if row.Start < master.slot {
			master.slot = row.Start
		}
		result.masters[master.id] = master
		for slot := row.Start; slot <= row.End; slot++ {
			if result.owners[slot] != "" {
				return nil, ErrCapabilitiesTopology
			}
			result.owners[slot] = master.id
			covered++
		}
	}
	if covered != 16384 {
		return nil, ErrCapabilitiesTopology
	}
	return result, nil
}

// capabilityRouteSelectors 业务作用：以固定穷举上界为每个主节点生成纯路由选择字符串，避免并发遍历未知数量节点或写入探测key。
// 参数说明：
// - ctx：同一探测期限，CPU枚举也响应取消。
// - topology：已完整校验且最多64个主节点的目录。
// 返回：每个代表slot的非空二字节选择值；预算、期限或覆盖不成立时拒绝，不创建任何Redis记录。
func capabilityRouteSelectors(ctx context.Context, topology *capabilityTopology) (map[int]string, error) {
	selectors := make(map[int]string, len(topology.masters))
	for _, master := range topology.masters {
		selectors[master.slot] = ""
	}
	remaining := len(selectors)
	// 二字节不可能包含非空hash-tag，其完整CRC16覆盖全部slot；65536次是固定的CPU上界。
	for value := 0; value < 65536; value++ {
		if value%256 == 0 {
			if err := layoutCallContext(ctx); err != nil {
				return nil, err
			}
		}
		slot := capabilityPairSlot(uint16(value))
		if selector, wanted := selectors[slot]; wanted && selector == "" {
			selectors[slot] = string([]byte{byte(value >> 8), byte(value)})
			remaining--
			if remaining == 0 {
				return selectors, nil
			}
		}
	}
	return nil, ErrCapabilitiesTopology
}

// capabilityPairSlot 业务作用：按Redis CRC16-XMODEM将二字节路由选择值映射到16384个slot，不形成持久业务身份。
// 参数说明：
// - value：枚举的完整二字节值，不允许用文本编码改变参与CRC的字节。
// 返回：Redis标准slot，只供既有ClusterClient定位借用主节点。
func capabilityPairSlot(value uint16) int {
	var crc uint16
	for _, character := range []byte{byte(value >> 8), byte(value)} {
		crc ^= uint16(character) << 8
		for bit := 0; bit < 8; bit++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return int(crc & 16383)
}

// capabilityNodeID 业务作用：限制Redis Cluster节点身份为完整四十位小写hex，防止残缺或不规范文本破坏覆盖比较。
// 参数说明：
// - value：真实目录中的节点ID，不执行任意对象格式化。
// 返回：精确合法时true，未知或无界身份不作为覆盖证据。
func capabilityNodeID(value string) bool {
	if len(value) != 40 {
		return false
	}
	for _, character := range value {
		if !(character >= '0' && character <= '9' || character >= 'a' && character <= 'f') {
			return false
		}
	}
	return true
}

// capabilityNodeAddress 业务作用：只接受有界、完整且非通配的目录地址用于前后证据比较，不据该文本另行连接。
// 参数说明：
// - value：服务器报告的节点地址，实际节点连接仍由原ClusterClient提供。
// 返回：完整地址时true；缺席、通配、控制字符、非法端口或预算失败时false。
func capabilityNodeAddress(value string) bool {
	if len(value) == 0 || len(value) > 512 || !utf8.ValidString(value) {
		return false
	}
	for _, character := range value {
		if character <= 32 || character == 127 {
			return false
		}
	}
	host, port, err := net.SplitHostPort(value)
	if err != nil || host == "" || host == "?" || host == "0.0.0.0" || host == "::" {
		return false
	}
	number, err := strconv.Atoi(port)
	return err == nil && number > 0 && number <= 65535
}

// capabilityMasterRole 业务作用：复验实际借用节点仍以主角色应答，路由缓存中的主节点标签不能替代角色证据。
// 参数说明：
// - raw：ROLE真实回复，不输出内部复制地址。
// - standalone：是否按单端点合同接纳明确给出主角色和副本数组的两项回复。
// 返回：完整主角色形状成立时true，其余角色或不完整回复拒绝。
func capabilityMasterRole(raw any, standalone bool) bool {
	fields, ok := raw.([]any)
	if !ok || len(fields) < 2 || len(fields) > 3 {
		return false
	}
	role, roleOK := fields[0].(string)
	replicas, replicasOK := fields[len(fields)-1].([]any)
	if !roleOK || role != "master" || !replicasOK || len(replicas) > MaxCapabilityMasters {
		return false
	}
	if len(fields) == 2 {
		// Dragonfly 单端点原生回复不含复制偏移，明确的主角色仍可核对。Cluster 主节点仍须给出完整偏移。
		return standalone
	}
	offset, offsetOK := fields[1].(int64)
	return offsetOK && offset >= 0
}

// capabilityReadUnavailable 业务作用：区分探测取消与命令读取不可用，正常停止不被机械记录为执行错误。
// 参数说明：
// - ctx：原来源额度仍有效的探测调用。
// 返回：已取消为上下文拒绝，其它读取失败为固定不可用，不解释任意底层正文。
func capabilityReadUnavailable(ctx context.Context) error {
	if ctx.Err() != nil {
		return ErrLayoutContext
	}
	return ErrCapabilitiesUnavailable
}
