package nadis

import (
	"bytes"
	"encoding/base64"
	"strings"

	json "github.com/go-json-experiment/json"
	"github.com/redis/go-redis/v9"
)

type proxyDLQField struct {
	FieldUTF8 string `json:"field_utf8"`
	FieldB64  string `json:"field_b64"`
	ValueUTF8 string `json:"value_utf8"`
	ValueB64  string `json:"value_b64"`
}

type proxyDLQBadEntry struct {
	Kind   string          `json:"_proxy_dlq"`
	Reason string          `json:"reason"`
	Stream string          `json:"stream"`
	Group  string          `json:"group"`
	ID     string          `json:"id"`
	Raw    []proxyDLQField `json:"raw"`
}

// disposeProxyMalformed 业务作用：按明确策略处置不能解包的原条目，转存时保留完整二进制字段。
// 参数说明：
// - node：原物理来源节点。
// - cluster：原共享组拓扑，可为空。
// - deliveries：已取得身份的坏信封，按实际读取保留有序字段。
// 返回：Drop 可直接确认，DLQ 只有实际取得全批有效 XADD 回执后才确认。
func (p *RunningProxy) disposeProxyMalformed(node redis.UniversalClient, cluster *redis.ClusterClient, deliveries []proxyDelivery) {
	if len(deliveries) == 0 || p.work.Err() != nil {
		return
	}
	ids := make([]string, len(deliveries))
	for index, delivery := range deliveries {
		ids[index] = delivery.entry.ID
	}
	if p.config.Poison == ProxyPoisonDLQ {
		bodies := make([][]byte, len(deliveries))
		for index, delivery := range deliveries {
			fields := make([]proxyDLQField, len(delivery.entry.Fields))
			for position, field := range delivery.entry.Fields {
				fields[position] = proxyDLQField{
					FieldUTF8: strings.ToValidUTF8(field.Event, "\uFFFD"),
					FieldB64:  base64.StdEncoding.EncodeToString([]byte(field.Event)),
					ValueUTF8: strings.ToValidUTF8(string(field.Raw), "\uFFFD"),
					ValueB64:  base64.StdEncoding.EncodeToString(field.Raw),
				}
			}
			body, err := json.Marshal(proxyDLQBadEntry{
				Kind:   "unparseable",
				Reason: delivery.failure,
				Stream: p.stream,
				Group:  p.group,
				ID:     ids[index],
				Raw:    fields,
			})
			if err != nil {
				p.recordProxyDLQ(0, err)
				return
			}
			bodies[index] = body
		}
		if err := p.writeProxyDLQ(bodies); !p.recordProxyDLQ(len(bodies), err) {
			return
		}
	}
	p.ackProxyIDs(node, cluster, ids)
}

// disposeProxyExceeded 业务作用：以实际投递次数授权超限处置；DLQ 转存前复验每一条原消息仍存在。
// 参数说明：
// - node：本轮已经验证的实际物理来源。
// - cluster：原共享组拓扑。
// - ids：实际被当前投递证据判为超限的条目。
// 返回：只有原信封完整且目标全部取得可信追加回执时才进入源确认。Drop 保持明确直接确认。
func (p *RunningProxy) disposeProxyExceeded(node redis.UniversalClient, cluster *redis.ClusterClient, ids []string) {
	if len(ids) == 0 || p.work.Err() != nil {
		return
	}
	if p.config.Poison == ProxyPoisonDLQ {
		bodies, err := p.readProxyPoisonBodies(node, cluster, ids)
		if err == nil {
			err = p.writeProxyDLQ(bodies)
		}
		if !p.recordProxyDLQ(len(bodies), err) {
			return
		}
	}
	p.ackProxyIDs(node, cluster, ids)
}

// readProxyPoisonBodies 业务作用：在原流上按精确 ID 批量重读每个超限条目的当前信封。
// 参数说明：
// - node：拥有原流真实节点。
// - cluster：可选拓扑来源。
// - ids：预期重读的实际消息 ID。
// 返回：所有信封和原身份、数量完全匹配后才返回标准 JSON。正文缺席或响应异常保留整批源 PEL。
func (p *RunningProxy) readProxyPoisonBodies(node redis.UniversalClient, cluster *redis.ClusterClient, ids []string) ([][]byte, error) {
	if err := p.work.Err(); err != nil {
		return nil, err
	}
	pipe := node.Pipeline()
	replies := make([]bytes.Buffer, len(ids))
	for index, id := range ids {
		cmd := redis.NewRawWriteToCmd(p.work, &replies[index], "XRANGE", p.stream, id, id)
		if err := pipe.Process(p.work, cmd); err != nil {
			return nil, err
		}
	}
	results, err := pipe.Exec(p.work)
	if err != nil || len(results) != len(ids) {
		refreshStreamRoute(p.work, cluster, err)
		return nil, newErr(KindCodec, "Proxy 死信重读缺少全批有效回执")
	}
	bodies := make([][]byte, len(ids))
	for index, id := range ids {
		parser := streamRESP{data: replies[index].Bytes()}
		rows, err := parser.entries(streamEntryList{
			stream: p.stream,
			count:  1,
			proxy:  true,
		})
		if err != nil || len(rows) != 1 || rows[0].ID != id || len(parser.data) != 0 {
			return nil, newErr(KindCodec, "Proxy 死信重读的身份或完整正文无效")
		}
		delivery := decodeProxyDelivery(rows[0])
		if delivery.failure != "" {
			return nil, newErr(KindCodec, "Proxy 死信重读没有唯一信封")
		}
		body, err := json.Marshal(delivery.envelope, json.Deterministic(true))
		if err != nil {
			return nil, newErr(KindCodec, "Proxy 死信原信封无法编码")
		}
		bodies[index] = body
	}
	return bodies, nil
}

// writeProxyDLQ 业务作用：在死信键自身的物理主节点一次派发目标批次，核对全部追加结果。
// 参数说明：
// - bodies：每个源条目对应的惟一死信 JSON。
// 返回：每个目标回执均为合法非零完整 Redis ID 时成功。部分成功或未知可能已写入，但不得确认源。
func (p *RunningProxy) writeProxyDLQ(bodies [][]byte) error {
	key := p.stream + ":dlq"
	node, cluster, err := streamNode(p.work, p.source, key)
	if err != nil {
		return err
	}
	pipe := node.Pipeline()
	commands := make([]streamAppendCommand, len(bodies))
	for index, body := range bodies {
		cmd := newStreamAppendCommand(p.work, []any{"XADD", key, "*", "data", body})
		if err := pipe.Process(p.work, cmd); err != nil {
			return err
		}
		commands[index] = cmd
	}
	if err := p.work.Err(); err != nil {
		return err
	}
	// 原目标与源可能跨物理节点，目标只允许单次尝试。回执完整以前保留全部源 PEL。
	results, err := pipe.Exec(p.work)
	if err != nil || len(results) != len(commands) {
		refreshStreamRoute(p.work, cluster, err)
		return newErr(KindPublishIndeterminate, "Proxy 死信追加缺少全批回执")
	}
	for _, cmd := range commands {
		if _, err := cmd.Result(); err != nil {
			return newErr(KindPublishIndeterminate, "Proxy 死信追加回执的身份无效")
		}
	}
	return nil
}

// recordProxyDLQ 业务作用：分别累计已证实转存数量和错误批次，供物理确认前的裁决。
// 参数说明：
// - count：当前目标批次的预计记录数。
// - err：当前批次是否缺少可信回执。
// 返回：整个批次都获确认时为真，其余保留源待确认责任。
func (p *RunningProxy) recordProxyDLQ(count int, err error) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.progress.DLQFailures++
		return false
	}
	p.progress.DLQWrites += uint64(count)
	return true
}
