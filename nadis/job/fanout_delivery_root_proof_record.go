package job

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"
)

var (
	ErrFanoutDeliveryProofRequest = errors.New("nadis/job: fanout delivery proof read request rejected")
	ErrFanoutDeliveryProofRead    = errors.New("nadis/job: fanout delivery proof read unavailable")
	ErrFanoutDeliveryProofRecord  = errors.New("nadis/job: fanout delivery proof record rejected")
	ErrFanoutDeliveryProofSource  = errors.New("nadis/job: fanout delivery proof identity mismatch")
)

//go:embed lua/read_fanout_delivery_root_proof.lua
var readFanoutDeliveryRootProofScript string

type FanoutDeliveryRootProofRecordDescription struct {
	Config              RuntimeConfig
	LayoutFingerprint   string
	RuntimeFingerprint  string
	RootScheduleShard   uint32
	Keys                [9]string
	Arguments           [37]string
	ProofDigest         string
	RootAttempt         int32
	CommittedAt         int64
	CompletionID        string
	DeliveryCursor      int32
	RequestIntentDigest string
}

type FanoutDeliveryRootProofRecord struct {
	request     *fanoutAcceptRequestState
	description FanoutDeliveryRootProofRecordDescription
	material    string
	native      *nativeInitialDeliveryObservation
}

// ReadFanoutDeliveryRootProof 业务作用：沿同私有接收请求有界观察已完整发布的普通根合同，不把历史证明提升为当前接收权。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，Source覆盖真实读取、完整解释和终态日志。
// - request：同私有Keyspace与完整RuntimeConfig冻结的原接收请求，调用期间不得并发替换wrapper。
// 返回：不可变历史记录；根缺席或原序号尚未完整投递时nil、nil，来源、类型、半态、字段或预算不成立拒绝。不写marker、读取参数、核验当前普通根或目标登记、不接收执行，也不清除旧Unknown。
func (p *RuntimeProfile) ReadFanoutDeliveryRootProof(ctx context.Context, request *FanoutAcceptRequest) (record *FanoutDeliveryRootProofRecord, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 公开坐标或另一私有来源的同形请求不能指定本profile的读取路径。
	if request == nil || request.state == nil || request.state.notification.keyspace != s.layout.keyspace || request.state.notification.config != s.description.Config {
		return nil, ErrFanoutDeliveryProofRequest
	}
	r := request.state
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutDeliveryProofRead(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消等待不代表底层读取或JSON验证已退出，额度保留到终态日志也真实结束。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			record, err = nil, ErrFanoutDeliveryProofRead
		}
		s.observeFanoutDeliveryProofRead(err)
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutDeliveryProofRead
		}
		completed = true
		return nil, err
	}
	record, err = s.readFanoutDeliveryRootProof(ctx, r, false)
	completed = true
	return record, err
}

// readFanoutDeliveryRootProof 业务作用：在调用方已持Source且确认marker后读取并完整解释同源原证明，供历史读取和当前复验共用。
// 参数说明：
// - ctx：已持原来源额度的同次总期限。
// - r：入口已固定的本私有接收请求。
// - claim：仅接收、领取及持权路径可以复验原生提交，公开扩展证明读取保持原合同。
// 返回：完整读记录、干净缺席或固定只读错误；不自行取得额度、输出日志、核验当前普通根或写入数据，调用方承担至真实退出的责任。
func (s *runtimeProfileState) readFanoutDeliveryRootProof(ctx context.Context, r *fanoutAcceptRequestState, claim bool) (*FanoutDeliveryRootProofRecord, error) {
	d := r.description
	codec, _ := d.WireCodec.WireName()
	raw, read, readErr := s.layout.source.evalFanoutRead(ctx, readFanoutDeliveryRootProofScript, []string{d.Notification.Keys[0]},
		d.Notification.Receiver.Qualifier, d.Notification.FanoutID, d.RootRunID, d.SnapshotID,
		d.Notification.Receiver.WorkerName, strconv.FormatInt(d.Notification.Receiver.ContractRevision, 10),
		d.Notification.Receiver.SchemaID, codec, strconv.FormatInt(int64(d.ShardTotal), 10), strconv.FormatInt(d.Notification.Seq, 10),
	)
	if err := s.layout.source.fanoutReadError(ctx, read, readErr, ErrFanoutDeliveryProofRead); err != nil {
		return nil, err
	}
	if fields, ok := raw.([]any); claim && ok && len(fields) == 1 && fields[0] == "NATIVE_CANDIDATE" {
		return s.readNativeFanoutClaim(ctx, r)
	}
	return s.parseFanoutDeliveryRootProof(r, raw)
}

// parseFanoutDeliveryRootProof 业务作用：整体验证原证明、完整配置与本Keyspace坐标，拒绝自洽但属于其它请求的历史材料。
// 参数说明：
// - request：入口已固定的本私有接收请求。
// - raw：一次有界只读Lua响应，不执行动态对象方法。
// 返回：同私有请求的完整不可变记录或干净缺席；摘要、规范JSON、元数据或路由不成立时无部分记录。
func (s *runtimeProfileState) parseFanoutDeliveryRootProof(request *fanoutAcceptRequestState, raw any) (*FanoutDeliveryRootProofRecord, error) {
	fields, ok := raw.([]any)
	if !ok {
		return nil, ErrFanoutDeliveryProofRecord
	}
	if len(fields) == 0 {
		return nil, nil
	}
	if len(fields) == 1 {
		if fields[0] == "IDENTITY_MISMATCH" {
			return nil, ErrFanoutDeliveryProofSource
		}
		return nil, ErrFanoutDeliveryProofRecord
	}
	if len(fields) != 8 {
		return nil, ErrFanoutDeliveryProofRecord
	}
	limits := [8]int{MaxFanoutDeliveryRootProofBytes, 64, 128, 16, 16, 16, 41, 16}
	var texts [8]string
	for i, value := range fields {
		text, ok := value.(string)
		if !ok || text == "" || len(text) > limits[i] || !utf8.ValidString(text) {
			return nil, ErrFanoutDeliveryProofRecord
		}
		texts[i] = text
	}
	digest := sha256.Sum256([]byte(texts[0]))
	if texts[1] != hex.EncodeToString(digest[:]) {
		return nil, ErrFanoutDeliveryProofRecord
	}
	var proof fanoutDeliveryRootProof
	if err := json.Unmarshal([]byte(texts[0]), &proof); err != nil {
		return nil, ErrFanoutDeliveryProofRecord
	}
	canonical, err := json.Marshal(proof)
	if err != nil || string(canonical) != texts[0] {
		return nil, ErrFanoutDeliveryProofRecord
	}
	if err = s.validateFanoutDeliveryRootProof(request, proof, texts); err != nil {
		return nil, err
	}
	attempt, _ := runRecordInteger(texts[4])
	committed, _ := runRecordInteger(texts[5])
	cursor, _ := runRecordInteger(texts[7])
	return &FanoutDeliveryRootProofRecord{
		request:  request,
		material: strings.Clone(texts[0]),
		description: FanoutDeliveryRootProofRecordDescription{
			Config:              proof.Config,
			LayoutFingerprint:   proof.LayoutFingerprint,
			RuntimeFingerprint:  proof.RuntimeFingerprint,
			RootScheduleShard:   proof.RootScheduleShard,
			Keys:                proof.Keys,
			Arguments:           proof.Arguments,
			ProofDigest:         strings.Clone(texts[1]),
			RootAttempt:         int32(attempt),
			CommittedAt:         committed,
			CompletionID:        strings.Clone(texts[6]),
			DeliveryCursor:      int32(cursor),
			RequestIntentDigest: request.description.IntentDigest,
		},
	}, nil
}

// validateFanoutDeliveryRootProof 业务作用：从本Keyspace重派生全部九坐标，并核对原请求、完整配置和固定等待关系，历史正文不能自行指定读取路由。
// 参数说明：
// - request：同源原接收请求及其稳定身份。
// - proof：已验证规范JSON和SHA256的有界证明。
// - metadata：同次原子读取的根原始元数据。
// 返回：完整一致时nil；来源、数值、配置、原窗口或任何坐标不符时拒绝，不执行当前普通根校验或I/O。
func (s *runtimeProfileState) validateFanoutDeliveryRootProof(request *fanoutAcceptRequestState, proof fanoutDeliveryRootProof, metadata [8]string) error {
	d := request.description
	n := d.Notification
	return s.validateFanoutDeliveryProofCoordinates(proof, metadata, fanoutDeliveryProofCoordinates{
		rootRunID:        d.RootRunID,
		fanoutID:         n.FanoutID,
		snapshotID:       d.SnapshotID,
		originExecutorID: d.OriginExecutorID,
		qualifier:        n.Receiver.Qualifier,
		shardTotal:       d.ShardTotal,
		seq:              n.Seq,
	})
}

type fanoutDeliveryProofCoordinates struct {
	rootRunID        string
	fanoutID         string
	snapshotID       string
	originExecutorID string
	qualifier        string
	shardTotal       int32
	seq              int64
}

// validateFanoutDeliveryProofCoordinates 业务作用：从持久与当前来源坐标共同复验普通根证明，供接收和发布恢复使用。
// 参数说明：
// - proof：已通过完整规范字节和摘要检查的原证明。
// - metadata：同一根已核对的提交、路由与投递游标。
// - coordinates：调用入口约束的原 Run、Fanout 和物理范围。
// 返回：原证明恰好属于当前根及布局时成功，所有路由均重新派生；本次验证不授予当前普通根等待资格。
func (s *runtimeProfileState) validateFanoutDeliveryProofCoordinates(proof fanoutDeliveryRootProof, metadata [8]string, coordinates fanoutDeliveryProofCoordinates) error {
	a := proof.Arguments
	if proof.Config != s.description.Config || proof.LayoutFingerprint != s.layout.description.Fingerprint || proof.RuntimeFingerprint != s.description.Fingerprint ||
		a[0] != coordinates.rootRunID || a[18] != a[0] || a[1] != coordinates.fanoutID || a[21] != a[1] ||
		a[22] != coordinates.snapshotID || a[19] != coordinates.originExecutorID || a[26] != metadata[2] ||
		a[23] != strconv.FormatInt(int64(coordinates.shardTotal), 10) || a[28] != coordinates.qualifier || a[3] != "COMMITTED" || a[4] != "" || a[6] != "" {
		return ErrFanoutDeliveryProofSource
	}
	var numbers [37]int64
	for _, i := range []int{2, 5, 8, 9, 12, 13, 17, 20, 23, 24, 25, 29, 30, 31, 36} {
		value, err := runRecordInteger(a[i])
		if err != nil || a[i] == "" || (value == 0 && i != 36) {
			return ErrFanoutDeliveryProofRecord
		}
		numbers[i] = value
	}
	for _, i := range []int{11, 15, 16, 35} {
		if !snapshotDigestText(a[i]) {
			return ErrFanoutDeliveryProofRecord
		}
	}
	if numbers[2] > 2147483647 || numbers[2] != numbers[25] || a[2] != metadata[4] || a[13] != metadata[5] || a[14] != metadata[6] || !manualFireStreamID(a[14]) ||
		numbers[5] != s.description.Config.FanoutMaxWaitMillis || numbers[8] != s.description.Config.RunRetentionMillis || numbers[9] != s.description.Config.VisibilityTimeoutMillis ||
		numbers[24] != s.description.Config.FanoutCreateTimeoutMillis || numbers[29] != int64(s.layout.description.ProtocolVersion) || numbers[36] != s.description.Config.ClockDriftAllowanceMillis ||
		numbers[13] > MaxPersistentInteger-numbers[5] || numbers[12] != numbers[13]+numbers[5] || numbers[13] >= numbers[17] ||
		!canonicalName(a[26]) || !canonicalName(a[27]) || a[32] == "" || len(a[32]) > 1024 {
		return ErrFanoutDeliveryProofRecord
	}
	if _, err := ParseConcurrency(a[34]); err != nil {
		return ErrFanoutDeliveryProofRecord
	}
	schema, err := definitionSchema(a[32], a[27])
	if err != nil || schema != a[32] {
		return ErrFanoutDeliveryProofRecord
	}
	var codecs []WireCodec
	for _, name := range strings.Split(a[33], ",") {
		codec, err := ParseWireCodec(name)
		if err != nil {
			return ErrFanoutDeliveryProofRecord
		}
		codecs = append(codecs, codec)
	}
	_, wire, err := definitionCodecs(codecs)
	if err != nil || wire != a[33] {
		return ErrFanoutDeliveryProofRecord
	}
	shard, err := runRecordInteger(metadata[3])
	cursor, cursorErr := runRecordInteger(metadata[7])
	if err != nil || cursorErr != nil || shard != int64(proof.RootScheduleShard) ||
		cursor <= coordinates.seq || cursor > int64(coordinates.shardTotal) {
		return ErrFanoutDeliveryProofRecord
	}
	k := &Keyspace{state: s.layout.keyspace}
	routed, err := k.ScheduleShard(a[26])
	if err != nil || routed != proof.RootScheduleShard {
		return ErrFanoutDeliveryProofSource
	}
	indexes, err := k.Shard(routed)
	if err != nil {
		return ErrFanoutDeliveryProofSource
	}
	job, err := k.Job(routed, a[26])
	if err != nil {
		return ErrFanoutDeliveryProofSource
	}
	root, err := k.Run(routed, coordinates.rootRunID)
	if err != nil {
		return ErrFanoutDeliveryProofSource
	}
	expected := [9]string{
		root,
		indexes.Waiting,
		indexes.Running,
		indexes.Visible,
		job.WaitQueue,
		indexes.Completion,
		job.Definition,
		indexes.Fences,
		indexes.Leases,
	}
	if proof.Keys != expected || a[7] != a[26] || a[10] != indexes.Prefix {
		return ErrFanoutDeliveryProofSource
	}
	return nil
}

// Description 业务作用：显式交付原普通根证明与桶观察的独立值副本，不提升为当前执行或接收许可。
// 参数说明: 无。
// 返回：完整配置、九键三十七参数及原元数据；空句柄拒绝，改写数组不影响原记录。
func (r *FanoutDeliveryRootProofRecord) Description() (FanoutDeliveryRootProofRecordDescription, error) {
	if r == nil || r.request == nil {
		return FanoutDeliveryRootProofRecordDescription{}, ErrFanoutDeliveryProofRecord
	}
	return r.description, nil
}

// String 业务作用：默认格式化保持根控制令牌、合同和路由材料私有。
// 参数说明: 无。
// 返回：固定读记录类别，不核验当前权威。
func (r FanoutDeliveryRootProofRecord) String() string {
	return "job.FanoutDeliveryRootProofRecord"
}

// GoString 业务作用：详细格式化不展开持久证明和接收请求。
// 参数说明: 无。
// 返回：固定记录类别。
func (r FanoutDeliveryRootProofRecord) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录原证明、控制令牌和目标身份。
// 参数说明: 无。
// 返回：固定字符串属性，不产生接收或执行动作。
func (r FanoutDeliveryRootProofRecord) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
