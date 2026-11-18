package job

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

var ErrFanoutAcceptMaterial = errors.New("nadis/job: fanout accept current material rejected")

//go:embed lua/read_fanout_accept_material.lua
var readFanoutAcceptMaterialTail string

var readFanoutAcceptMaterialScript = `
if #KEYS ~= 2 or #ARGV ~= 13 then
    return {'LIMIT'}
end

-- currentShard 业务作用：保留原来源、协议与完整字段预算门禁，不在根快照读取之前解释外来参数。
-- 参数说明: 无。
-- 返回：原完整投影、干净缺席或固定拒绝，不取得执行权。
local function currentShard()
` + readFanoutShardScript + "\nend\n" + readFanoutAcceptMaterialTail

type fanoutAcceptMaterial struct {
	record      *FanoutShardRecord
	snapshot    string
	receivedBy  string
	receivedAt  int64
	selectedAt  int64
	rootFields  [6]string
	beginDigest string
}

// readFanoutAcceptMaterial 业务作用：在同次Source责任内绑定当前完整分片、原根快照成员和请求参数见证，不信任单独被改写的assignment。
// 参数说明：
// - ctx：已持Source且确认两marker的原总预算。
// - request：本地catalog已经固定的精确原声明请求。
// - plan：本声明与原codec对应的完整快照接受域。
// 返回：供同次最终桶复验使用的私有材料；快照、分片、参数、接收字段或来源不成立整体拒绝，不输出日志或写入。
func (s *runtimeProfileState) readFanoutAcceptMaterial(ctx context.Context, request *fanoutAcceptRequestState, plan fanoutSnapshotPlan) (*fanoutAcceptMaterial, error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	d := request.description
	n := d.Notification
	codec, _ := d.WireCodec.WireName()
	raw, err := s.layout.source.client.Eval(ctx, readFanoutAcceptMaterialScript, []string{
		n.Keys[1],
		n.Keys[0],
	}, MaxFanoutShardRecordBytes, n.Receiver.Qualifier, strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		n.FanoutID, strconv.FormatInt(n.Seq, 10), n.ExecutionKey, d.RootRunID, d.SnapshotID,
		n.Receiver.WorkerName, strconv.FormatInt(n.Receiver.ContractRevision, 10), n.Receiver.SchemaID, codec,
		strconv.FormatInt(int64(d.ShardTotal), 10),
	).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutAcceptMaterial
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) != 5 {
		return nil, ErrFanoutAcceptMaterial
	}
	encoded, ok := fields[0].(string)
	if !ok || len(encoded) == 0 || len(encoded) > 4*1024*1024 {
		return nil, ErrFanoutAcceptMaterial
	}
	record, err := s.layout.parseFanoutShardRecord(n.FanoutID, n.Seq, n.ExecutionKey, fields[1])
	if err != nil || !s.matchFanoutAcceptRecord(request, record) {
		return nil, ErrFanoutAcceptMaterial
	}
	snapshot, err := decodeFanoutAcceptSnapshot(encoded, plan)
	if err != nil || snapshot.state.description.SnapshotID != d.SnapshotID || len(snapshot.state.description.Members) != int(d.ShardTotal) {
		return nil, ErrFanoutAcceptMaterial
	}
	member := snapshot.state.description.Members[n.Seq]
	// 分片字段可以被独立改写，原完整快照仍须将此稳定序号绑定到同一启动实例和原分配修订。
	if member.NodeIdentity != n.Receiver.Identity.NodeIdentity || member.ExecutorID != n.Receiver.Identity.ExecutorID ||
		member.StartupID != n.Receiver.Identity.StartupID || member.HeartbeatRevision != d.TargetHeartbeatRevision {
		return nil, ErrFanoutAcceptMaterial
	}
	material := &fanoutAcceptMaterial{
		record:     record,
		snapshot:   strings.Clone(encoded),
		selectedAt: snapshot.state.description.SelectedAt,
	}
	rootFields, ok := fields[4].([]any)
	if !ok || len(rootFields) != 6 {
		return nil, ErrFanoutAcceptMaterial
	}
	limits := [6]int{16, 16, 32, 64, 16, 64}
	for i, value := range rootFields {
		text, ok := value.(string)
		if !ok || len(text) == 0 || len(text) > limits[i] {
			return nil, ErrFanoutAcceptMaterial
		}
		material.rootFields[i] = strings.Clone(text)
	}
	if record.description.State == StateReceived {
		by, ok := fields[2].(string)
		at, atOK := fields[3].(string)
		if !ok || !atOK || by != n.Receiver.Identity.ExecutorID || at == "" || len(at) > 16 {
			return nil, ErrFanoutAcceptMaterial
		}
		value, parseErr := runRecordInteger(at)
		if parseErr != nil || value <= 0 || value > MaxPersistentInteger-s.description.Config.MinScanIntervalMillis ||
			record.description.StartVisibleAt != value+s.description.Config.MinScanIntervalMillis {
			return nil, ErrFanoutAcceptMaterial
		}
		material.receivedBy, material.receivedAt = strings.Clone(by), value
	} else if fields[2] != nil && fields[2] != false || fields[3] != nil && fields[3] != false {
		return nil, ErrFanoutAcceptMaterial
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	return material, nil
}

// bindFanoutAcceptRootMaterial 业务作用：从当前桶完整创建材料重算原Begin与Commit摘要，将快照及计划绑定到当前普通根保存的原意图。
// 参数说明：
// - request：已固定的原私有请求。
// - proof：本次重新读取且已核对当前普通根的完整原合同。
// - material：本次桶内原快照和有界创建字段，不是公开描述。
// 返回：原完整摘要及数值关系成立时仅保存重派生的私有Begin摘要；字段、快照时刻、策略或任一原意图不符拒绝，不访问Redis。
func (s *runtimeProfileState) bindFanoutAcceptRootMaterial(request *fanoutAcceptRequestState, proof *FanoutDeliveryRootProofRecord, material *fanoutAcceptMaterial) error {
	d := request.description
	f := material.rootFields
	timeout, timeoutErr := runRecordInteger(f[0])
	retries, retryErr := runRecordInteger(f[1])
	totalBytes, bytesErr := runRecordInteger(f[4])
	if timeoutErr != nil || timeout <= 0 || retryErr != nil || retries > 2147483647 || bytesErr != nil ||
		totalBytes < int64(d.ParameterBytes) || totalBytes > int64(s.description.Config.FanoutMaxTotalParameterBytes) ||
		!snapshotDigestText(f[3]) || !snapshotDigestText(f[5]) || material.selectedAt-proof.description.CommittedAt > s.description.Config.ClockDriftAllowanceMillis {
		return ErrFanoutAcceptMaterial
	}
	if _, err := ParseFanoutFailurePolicy(f[2]); err != nil {
		return ErrFanoutAcceptMaterial
	}
	codec, _ := d.WireCodec.WireName()
	a := proof.description.Arguments
	if f[3] != a[16] {
		return ErrFanoutAcceptMaterial
	}
	parts := []string{
		d.Notification.FanoutID, d.RootRunID, a[2], d.SnapshotID, material.snapshot,
		d.Notification.Receiver.WorkerName, strconv.FormatInt(d.Notification.Receiver.ContractRevision, 10),
		d.Notification.Receiver.SchemaID, codec, strconv.FormatInt(int64(d.ShardTotal), 10),
		f[0], f[1], f[2], a[24], a[7], strconv.FormatUint(uint64(proof.description.RootScheduleShard), 10),
		d.Notification.Receiver.Qualifier, a[17], a[35], s.layout.description.Fingerprint, s.description.Fingerprint,
		d.Notification.Receiver.Namespace,
	}
	begin := framedJobDigest(parts...)
	beginDigest := hex.EncodeToString(begin[:])
	indices, err := (&Keyspace{
		state: s.layout.keyspace,
	}).Fanout(d.Notification.Bucket)
	if err != nil {
		return ErrFanoutAcceptMaterial
	}
	commit := framedJobDigest("fanout_commit", f[3], a[17], beginDigest, a[35], d.Keys[0], indices.Roots, indices.Completion, d.Notification.FanoutID)
	if hex.EncodeToString(commit[:]) != a[15] {
		return ErrFanoutAcceptMaterial
	}
	material.beginDigest = beginDigest
	return nil
}

// matchFanoutAcceptRecord 业务作用：将当前完整分片与入口原观察逐项绑定，接收状态前进不能掩盖参数替换或执行控制。
// 参数说明：
// - request：本次原私有请求及有界参数摘要。
// - record：当前同私有Keyspace解析的完整投影。
// 返回：原身份、合同、分配和参数见证保持时true；只允许未执行的AWAITING_RECEIPT或完整RECEIVED投影，不授予接收权。
func (s *runtimeProfileState) matchFanoutAcceptRecord(request *fanoutAcceptRequestState, record *FanoutShardRecord) bool {
	if record == nil || record.description == nil || record.keyspace != s.layout.keyspace {
		return false
	}
	o, d := record.description, request.description
	n := d.Notification
	if o.Qualifier != n.Receiver.Qualifier || o.Namespace != n.Receiver.Namespace || o.Bucket != n.Bucket ||
		o.ProtocolVersion != s.layout.description.ProtocolVersion || o.FanoutID != n.FanoutID || o.Seq != n.Seq || int64(o.ShardIndex) != n.Seq ||
		o.RootRunID != d.RootRunID || o.SnapshotID != d.SnapshotID || o.ShardTotal != d.ShardTotal ||
		o.WorkerName != n.Receiver.WorkerName || o.ContractRevision != n.Receiver.ContractRevision || o.SchemaID != n.Receiver.SchemaID || o.WireCodec != d.WireCodec ||
		o.ExecutionKey != n.ExecutionKey || o.TargetNodeIdentity != n.Receiver.Identity.NodeIdentity || o.TargetStartupID != n.Receiver.Identity.StartupID ||
		o.TargetHeartbeatRevision != d.TargetHeartbeatRevision || o.AssignmentEpoch != n.AssignmentEpoch || o.AssignmentCount != d.AssignmentCount ||
		o.ReceiptRetryCount != d.ReceiptRetryCount || o.ReadyWakeupCount != d.ReadyWakeupCount || o.OriginExecutorID != d.OriginExecutorID ||
		o.InboxMessageID != n.MessageID || o.ReceiptDeadlineAt != d.ReceiptDeadlineAt || o.Attempt != 0 || o.AttemptToken != "" || o.Owner != "" || o.LeaseUntil != 0 {
		return false
	}
	if o.State != StateAwaitingReceipt && o.State != StateReceived || o.State == StateAwaitingReceipt && o.StartVisibleAt != 0 {
		return false
	}
	size := len(o.ParameterPayload) / 4 * 3
	if strings.HasSuffix(o.ParameterPayload, "==") {
		size -= 2
	} else if strings.HasSuffix(o.ParameterPayload, "=") {
		size--
	}
	if size != d.ParameterBytes || size > int(s.description.Config.MaxParameterBytes) {
		return false
	}
	digest := sha256.New()
	var buffer [4096]byte
	for offset := 0; offset < len(o.ParameterPayload); {
		size := copy(buffer[:], o.ParameterPayload[offset:])
		_, _ = digest.Write(buffer[:size])
		offset += size
	}
	return hex.EncodeToString(digest.Sum(nil)) == d.ParameterDigest
}

// decodeFanoutAcceptSnapshot 业务作用：从有界根载荷恢复完整有序快照并重算原摘要，成员预算在逐项解码前生效。
// 参数说明：
// - encoded：当前根的规范标准Base64快照，不是业务参数。
// - plan：本声明原codec与完整成员预算，不提供当前存活许可。
// 返回：规范唯一JSON与原完整摘要成立的历史快照；超量、未知字段、重复或非规范材料拒绝，不接受截断成员前缀。
func decodeFanoutAcceptSnapshot(encoded string, plan fanoutSnapshotPlan) (*ClusterSnapshot, error) {
	decoded, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || base64.StdEncoding.EncodeToString(decoded) != encoded {
		return nil, ErrFanoutAcceptMaterial
	}
	var document struct {
		SnapshotID     string          `json:"snapshotId"`
		WorkerName     string          `json:"workerName"`
		SelectedAt     int64           `json:"selectedAt"`
		Members        json.RawMessage `json:"members"`
		SnapshotDigest string          `json:"snapshotDigest"`
	}
	if err = json.Unmarshal(decoded, &document); err != nil || document.WorkerName != plan.declaration.description.WorkerName {
		return nil, ErrFanoutAcceptMaterial
	}
	decoder := json.NewDecoder(bytes.NewReader(document.Members))
	decoder.DisallowUnknownFields()
	token, err := decoder.Token()
	if err != nil || token != json.Delim('[') {
		return nil, ErrFanoutAcceptMaterial
	}
	raw := []any{
		"OK",
		strconv.FormatInt(document.SelectedAt, 10),
	}
	count := 0
	for decoder.More() {
		// 任意小对象组成的巨大数组也不能先分配成完整成员切片，再按1024项预算拒绝。
		if count >= plan.limit {
			return nil, ErrFanoutAcceptMaterial
		}
		var member ExecutorMember
		if err := decoder.Decode(&member); err != nil {
			return nil, ErrFanoutAcceptMaterial
		}
		raw = append(raw, member.NodeIdentity, member.ExecutorID, member.StartupID, member.ApplicationName,
			member.Runtime, member.ImplementationDigest, strconv.FormatInt(member.HeartbeatRevision, 10),
		)
		count++
	}
	if token, err = decoder.Token(); err != nil || token != json.Delim(']') || count == 0 {
		return nil, ErrFanoutAcceptMaterial
	}
	snapshot, err := parseClusterSnapshot(raw, plan)
	if err != nil || snapshot.state.description.SnapshotID != document.SnapshotID || snapshot.state.description.SnapshotDigest != document.SnapshotDigest ||
		!bytes.Equal(snapshot.state.wireJSON, decoded) {
		return nil, ErrFanoutAcceptMaterial
	}
	return snapshot, nil
}
