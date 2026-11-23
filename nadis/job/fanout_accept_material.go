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

//go:embed lua/read_fanout_start_material.lua
var readFanoutStartMaterialTail string

var readFanoutAcceptMaterialScript = `
if #KEYS ~= 2 or #ARGV ~= 13 then
    return {'LIMIT'}
end

-- currentShard 业务作用：保留原来源、协议与完整字段预算门禁，不在根快照读取之前解释外来参数。
-- 参数说明: 无。
-- 返回：原完整投影、干净缺席或固定拒绝，不取得执行权。
local function currentShard()
` + readFanoutShardScript + "\nend\n" + readFanoutAcceptMaterialTail

var readFanoutStartMaterialScript = readFanoutAcceptMaterialScript[:len(readFanoutAcceptMaterialScript)-len(readFanoutAcceptMaterialTail)] + readFanoutStartMaterialTail

type fanoutAcceptMaterial struct {
	record      *FanoutShardRecord
	snapshot    string
	receivedBy  string
	receivedAt  int64
	selectedAt  int64
	rootFields  [6]string
	beginDigest string
	startedAt   int64
	capacityAt  string
	fence       int64
}

// readFanoutAcceptMaterial 业务作用：在同次Source责任内绑定当前分片、原批次快照与请求参数见证，保留原快照和当前代次各自的责任。
// 参数说明：
// - ctx：已持Source且确认两marker的原总预算。
// - request：本地catalog已经固定的精确原声明请求。
// - plan：本声明与原codec对应的完整快照接受域。
// 返回：供同次最终桶复验使用的私有材料；快照、分片、参数、接收字段或来源不成立整体拒绝，不输出日志或写入。
func (s *runtimeProfileState) readFanoutAcceptMaterial(ctx context.Context, request *fanoutAcceptRequestState, plan fanoutSnapshotPlan) (*fanoutAcceptMaterial, error) {
	return s.readFanoutCurrentMaterial(ctx, request, plan, false)
}

// readFanoutStartMaterial 业务作用：读取初次或重试领取及同owner租约采用所需的完整当前材料，执行控制只能沿本次服务器观察解释。
// 参数说明：
// - ctx：已持Source的原总预算。
// - request：本catalog原接收链的不可变材料。
// - plan：本声明与codec的完整快照接受域。
// 返回：完整RECEIVED或RUNNING材料及有界容量和Ready唤醒历史；缺失、外来控制或原参数见证不符整体拒绝，不写入。
func (s *runtimeProfileState) readFanoutStartMaterial(ctx context.Context, request *fanoutAcceptRequestState, plan fanoutSnapshotPlan) (*fanoutAcceptMaterial, error) {
	return s.readFanoutCurrentMaterial(ctx, request, plan, true)
}

// readFanoutCurrentMaterial 业务作用：统一原根与参数的当前读取和重派生，接收与领取保持各自封闭状态边界。
// 参数说明：
// - ctx：同次已持Source的存活总预算。
// - request：本地原请求，历史元数据不能代替当前分配。
// - plan：完整快照、合同与成员数接受域。
// - starting：仅内部领取路径允许读取执行或重试历史；普通接收仍拒绝这些状态。
// 返回：绑定原快照与创建合同的当前材料；任何字段、状态或预算不成立拒绝，不输出正文或改写记录。
func (s *runtimeProfileState) readFanoutCurrentMaterial(ctx context.Context, request *fanoutAcceptRequestState, plan fanoutSnapshotPlan, starting bool) (*fanoutAcceptMaterial, error) {

	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	d := request.description
	n := d.Notification
	codec, _ := d.WireCodec.WireName()
	script := readFanoutAcceptMaterialScript
	if starting {
		script = readFanoutStartMaterialScript
	}
	raw, err := s.layout.source.client.Eval(ctx, script, []string{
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
	expectedFields := 5
	reassigned := n.AssignmentEpoch > 0
	if starting {
		expectedFields = 7
		if reassigned {
			expectedFields++
		}
	}
	if !ok || len(fields) != expectedFields {
		return nil, ErrFanoutAcceptMaterial
	}
	encoded, ok := fields[0].(string)
	if !ok || len(encoded) == 0 || len(encoded) > 4*1024*1024 {
		return nil, ErrFanoutAcceptMaterial
	}
	record, err := s.layout.parseFanoutShardRecord(n.FanoutID, n.Seq, n.ExecutionKey, fields[1])
	if err != nil || !s.matchFanoutCurrentRecord(request, record, starting) {
		return nil, ErrFanoutAcceptMaterial
	}
	snapshot, err := decodeFanoutAcceptSnapshot(encoded, plan)
	if err != nil || snapshot.state.description.SnapshotID != d.SnapshotID || len(snapshot.state.description.Members) != int(d.ShardTotal) {
		return nil, ErrFanoutAcceptMaterial
	}
	if !reassigned {
		// 首次分配由原快照绑定，正代次通过同一物理身份上的当前目标与收件索引独立复验。
		member := snapshot.state.description.Members[n.Seq]
		if member.NodeIdentity != n.Receiver.Identity.NodeIdentity || member.ExecutorID != n.Receiver.Identity.ExecutorID ||
			member.StartupID != n.Receiver.Identity.StartupID || member.HeartbeatRevision != d.TargetHeartbeatRevision {
			return nil, ErrFanoutAcceptMaterial
		}
	}
	material := &fanoutAcceptMaterial{
		record:     record,
		snapshot:   strings.Clone(encoded),
		selectedAt: snapshot.state.description.SelectedAt,
	}
	if starting && fields[6] != nil && fields[6] != false {
		text, present := fields[6].(string)
		value, parseErr := runRecordInteger(text)
		if !present || len(text) == 0 || len(text) > 16 || parseErr != nil || value <= 0 || strconv.FormatInt(value, 10) != text || record.description.State != StateReceived {
			return nil, ErrFanoutAcceptMaterial
		}
		material.capacityAt = strings.Clone(text)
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
	if record.description.State == StateReceived || starting && record.description.State == StateRunning {
		by, ok := fields[2].(string)
		at, atOK := fields[3].(string)
		if !ok || !atOK || by != n.Receiver.Identity.ExecutorID || at == "" || len(at) > 16 {
			return nil, ErrFanoutAcceptMaterial
		}
		value, parseErr := runRecordInteger(at)
		visible := record.description.StartVisibleAt
		initial := record.description.Attempt == 0 || reassigned && request.priorToken == 0
		capacity := material.capacityAt != ""
		running := starting && record.description.State == StateRunning
		plainReady := starting && record.description.State == StateReceived && record.description.ReadyWakeupCount > 0
		// 无容量的初次Ready唤醒必须同时推进原可见点；容量、重试和运行态仍沿各自真实因果核对，历史计数不单独授予执行权。
		if parseErr != nil || value <= 0 || value > MaxPersistentInteger-s.description.Config.MinScanIntervalMillis ||
			!running && !capacity && initial && ((!plainReady && visible != value+s.description.Config.MinScanIntervalMillis) ||
				(plainReady && visible <= value+s.description.Config.MinScanIntervalMillis)) ||
			visible < value {
			return nil, ErrFanoutAcceptMaterial
		}
		material.receivedBy, material.receivedAt = strings.Clone(by), value
	} else if reassigned {
		if fields[2] != "" || fields[3] != "" {
			return nil, ErrFanoutAcceptMaterial
		}
	} else if fields[2] != nil && fields[2] != false || fields[3] != nil && fields[3] != false {
		return nil, ErrFanoutAcceptMaterial
	}
	if starting {
		if reassigned {
			text, ok := fields[7].(string)
			fence, parseErr := runRecordInteger(text)
			row := record.description
			if !ok || parseErr != nil || (row.Attempt == 0 && text != "") || (row.Attempt > 0 && fence <= 0) ||
				(row.State == StateRunning && text != row.AttemptToken) {
				return nil, ErrFanoutAcceptMaterial
			}
			material.fence = fence
		}
		text, present := fields[5].(string)
		if record.description.Attempt > 0 {
			value, parseErr := runRecordInteger(text)
			lease := s.description.Config.LeaseMillis
			// 改派首领保留接收前的旧开始时刻，同代次业务重试则保留接收后实际发生的执行。
			if !present || text == "" || parseErr != nil || value <= 0 || value > MaxPersistentInteger-lease ||
				((!reassigned || request.priorToken > 0) && value < material.receivedAt) ||
				(reassigned && request.priorToken == 0 && record.description.State == StateReceived && value > material.receivedAt) ||
				record.description.State == StateRunning && (value < record.description.StartVisibleAt || record.description.LeaseUntil < value+lease) ||
				record.description.State == StateReceived && value >= record.description.StartVisibleAt {
				return nil, ErrFanoutAcceptMaterial
			}
			material.startedAt = value
		} else if fields[5] != nil && fields[5] != false {
			return nil, ErrFanoutAcceptMaterial
		}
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

// matchFanoutCurrentRecord 业务作用：独立核对初次、重试和当前执行控制，再复用原不可变身份与参数见证比较。
// 参数说明：
// - request：原接收链的私有元数据与参数摘要。
// - record：本次同源完整分片观察，不在调用中修改。
// - starting：当前内部入口是否允许领取或原owner采用。
// 返回：初投接收或执行历史保持原材料时true；执行token、owner、状态或参数不符为false，不归还或授予权限。
func (s *runtimeProfileState) matchFanoutCurrentRecord(request *fanoutAcceptRequestState, record *FanoutShardRecord, starting bool) bool {
	if !starting {
		return s.matchFanoutAcceptRecord(request, record)
	}
	if record == nil || record.description == nil {
		return false
	}
	description := *record.description
	if description.State != StateReceived && description.State != StateRunning {
		return false
	}
	// Ready唤醒或容量协调可改变计数；这里只复用不可变接收见证，最终桶仍须核对当前计数、容量字段及ready索引。
	description.ReadyWakeupCount = request.description.ReadyWakeupCount
	if request.description.Notification.AssignmentEpoch > 0 {
		// 正代次必须沿这次定位的历史前进，重试请求与首次交接请求不能采用彼此的执行结果。
		maximum := request.notification.receiver.definition.description.MaxAttempts
		if description.State == StateReceived {
			priorToken := ""
			if request.priorToken > 0 {
				priorToken = strconv.FormatInt(request.priorToken, 10)
			}
			if description.Attempt != request.priorAttempt || description.Attempt >= maximum || description.AttemptToken != priorToken {
				return false
			}
		} else {
			token, err := runRecordInteger(description.AttemptToken)
			if err != nil || token <= 0 || description.Owner != request.description.Notification.Receiver.Identity.ExecutorID ||
				(request.priorToken > 0 && token-1 != request.priorToken) ||
				description.LeaseUntil <= 0 || int64(description.Attempt) != int64(request.priorAttempt)+1 || description.Attempt > maximum {
				return false
			}
			description.State = StateReceived
			description.Attempt = request.priorAttempt
			description.Owner = ""
			description.LeaseUntil = 0
		}
		description.AttemptToken = ""
	} else if description.Attempt > 0 {
		token, err := runRecordInteger(description.AttemptToken)
		maximum := request.notification.receiver.definition.description.MaxAttempts
		if err != nil || token <= 0 || description.AttemptToken != strconv.FormatInt(token, 10) || description.Attempt > maximum ||
			description.State == StateRunning && (description.Owner != request.description.Notification.Receiver.Identity.ExecutorID || description.LeaseUntil <= 0) ||
			description.State == StateReceived && (description.Attempt >= maximum || description.Owner != "" || description.LeaseUntil != 0) {
			return false
		}
		// 比较副本只复用历史不变量；原执行字段独立保留，最终桶仍须复验原owner/token、fence与租约索引。
		description.State = StateReceived
		description.Attempt = 0
		description.AttemptToken = ""
		description.Owner = ""
		description.LeaseUntil = 0
	}
	copy := *record
	copy.description = &description
	return s.matchFanoutAcceptRecord(request, &copy)
}

// matchFanoutAcceptRecord 业务作用：将当前完整分片与入口原观察逐项绑定，接收状态前进不能掩盖参数替换或执行控制。
// 参数说明：
// - request：本次原私有请求及有界参数摘要。
// - record：当前同私有Keyspace解析的完整投影。
// 返回：原身份、合同和参数见证保持且当前代次尚未持权时true，正代次须保留冻结的旧尝试数。
func (s *runtimeProfileState) matchFanoutAcceptRecord(request *fanoutAcceptRequestState, record *FanoutShardRecord) bool {
	if record == nil || record.description == nil || record.keyspace != s.layout.keyspace {
		return false
	}
	o, d := record.description, request.description
	n := d.Notification
	var attempt int32
	if n.AssignmentEpoch > 0 {
		attempt = request.priorAttempt
	}
	if o.Qualifier != n.Receiver.Qualifier || o.Namespace != n.Receiver.Namespace || o.Bucket != n.Bucket ||
		o.ProtocolVersion != s.layout.description.ProtocolVersion || o.FanoutID != n.FanoutID || o.Seq != n.Seq || int64(o.ShardIndex) != n.Seq ||
		o.RootRunID != d.RootRunID || o.SnapshotID != d.SnapshotID || o.ShardTotal != d.ShardTotal ||
		o.WorkerName != n.Receiver.WorkerName || o.ContractRevision != n.Receiver.ContractRevision || o.SchemaID != n.Receiver.SchemaID || o.WireCodec != d.WireCodec ||
		o.ExecutionKey != n.ExecutionKey || o.TargetNodeIdentity != n.Receiver.Identity.NodeIdentity || o.TargetStartupID != n.Receiver.Identity.StartupID ||
		o.TargetHeartbeatRevision != d.TargetHeartbeatRevision || o.AssignmentEpoch != n.AssignmentEpoch || o.AssignmentCount != d.AssignmentCount ||
		o.ReceiptRetryCount != d.ReceiptRetryCount || o.ReadyWakeupCount != d.ReadyWakeupCount || o.OriginExecutorID != d.OriginExecutorID ||
		o.InboxMessageID != n.MessageID || o.ReceiptDeadlineAt != d.ReceiptDeadlineAt || o.Attempt != attempt || o.AttemptToken != "" || o.Owner != "" || o.LeaseUntil != 0 {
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
