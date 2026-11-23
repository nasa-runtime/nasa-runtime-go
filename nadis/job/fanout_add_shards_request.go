package job

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"log/slog"
	"strconv"
)

var ErrFanoutAddShardsRequest = errors.New("nadis/job: fanout shard publication declaration rejected")

type FanoutAddShardsRequestDescription struct {
	Qualifier          string
	Namespace          string
	Bucket             uint32
	FanoutID           string
	RootRunID          string
	SnapshotID         string
	WorkerName         string
	ContractRevision   int64
	SchemaID           string
	WireCodec          WireCodec
	OriginExecutorID   string
	ShardTotal         int32
	BatchSize          int32
	BatchCount         int32
	PayloadBytes       int64
	PreparedDeadlineAt int64
	PlanDigest         string
}

type FanoutAddShardsBatchDescription struct {
	FanoutID           string
	SnapshotID         string
	Offset             int32
	Count              int32
	ShardTotal         int32
	PreparedDeadlineAt int64
	PlanDigest         string
	Keys               []string
	Arguments          []string
}

type FanoutAddShardsRequest struct {
	state *fanoutAddShardsRequestState
}

type fanoutAddShardsRequestState struct {
	description FanoutAddShardsRequestDescription
	batches     []*fanoutAddShardsBatchState
}

type FanoutAddShardsBatch struct {
	state *fanoutAddShardsBatchState
}

type fanoutAddShardsBatchState struct {
	begun        *fanoutBeginRequestState
	config       RuntimeConfig
	payloadBytes int64
	description  FanoutAddShardsBatchDescription
}

// NewFanoutAddShardsRequest 业务作用：从已确认桶创建及原成员顺序冻结完整分片参数和有界写入批次，任何不一致在形成计划前整体拒绝。
// 参数说明：
// - begun：本profile原私有来源及完整运行参数下的OK或ADOPTED桶创建回执，不能从公开描述或Unknown重建。
// - payloads：与原快照成员按位置一一对应的非空完整集合，每片Schema及codec须与已冻结目标相同；构造期间不得并发改写切片或wrapper。
// 返回：纯内存不可变写入计划，沿原普通根执行器作为origin并保存完整计划摘要；数量、合同或单片及累计预算不成立整体拒绝。不访问Redis、不发布分片、不确认当前窗口，也不授予执行或提交许可。
func (p *RuntimeProfile) NewFanoutAddShardsRequest(begun *FanoutBeginResult, payloads []*Payload) (*FanoutAddShardsRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if begun == nil || begun.description == nil || begun.begun == nil || (begun.description.Code != FanoutBeginOK && begun.description.Code != FanoutBeginAdopted) {
		return nil, ErrFanoutAddShardsRequest
	}
	r := begun.begun
	if r.prepared.declaration.keyspace != s.layout.keyspace || r.config != s.description.Config || r.prepared.config != s.description.Config {
		return nil, ErrFanoutAddShardsRequest
	}
	v := r.description
	members := r.prepared.snapshot.description.Members
	// 原快照顺序就是稳定分片分配，缺项、多项或截断会把参数交给错误目标，不能先形成可发布的部分批次。
	if len(payloads) == 0 || len(payloads) != len(members) || len(payloads) != int(v.ShardTotal) || len(payloads) > MaxSnapshotMembers {
		return nil, ErrFanoutAddShardsRequest
	}
	states := make([]*payloadState, len(payloads))
	total := int64(0)
	for index, payload := range payloads {
		if payload == nil || payload.state == nil {
			return nil, ErrFanoutAddShardsRequest
		}
		state := payload.state
		size := int64(len(state.bytes))
		// 先完整核对原始字节预算再编码与分批，Base64膨胀不能掩盖超量或形成前序可提交材料。
		if state.description.SchemaID != v.SchemaID || state.description.Codec != v.WireCodec || size > int64(r.config.MaxParameterBytes) || total > int64(r.config.FanoutMaxTotalParameterBytes)-size {
			return nil, ErrFanoutAddShardsRequest
		}
		total += size
		states[index] = state
	}
	k := &Keyspace{state: r.prepared.declaration.keyspace}
	codec, err := v.WireCodec.WireName()
	if err != nil {
		return nil, ErrFanoutAddShardsRequest
	}
	origin := r.prepared.description.ExecutorID
	batchSize := int(r.config.FanoutDeliveryBatchSize)
	// 批次数不先相加，避免极大合法批量配置在32位节点溢出后形成错误的分配预算。
	batchCount := (len(members)-1)/batchSize + 1
	batches := make([]*fanoutAddShardsBatchState, 0, batchCount)
	parts := s.fanoutShardPlanDigestHeader(v, origin, r.prepared.description.AttemptToken)
	for offset := 0; offset < len(members); offset += batchSize {
		end := min(offset+batchSize, len(members))
		keys := make([]string, 1, end-offset+1)
		keys[0] = v.Keys[0]
		args := make([]string, 4, 4+15*(end-offset))
		args[0], args[1], args[2], args[3] = v.SnapshotID, strconv.Itoa(end-offset), v.Qualifier, strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10)
		for index := offset; index < end; index++ {
			seq := int64(index)
			shard, err := k.FanoutShard(v.FanoutID, seq)
			if err != nil {
				return nil, ErrFanoutAddShardsRequest
			}
			execution, err := k.ExecutionKey(v.FanoutID, seq)
			if err != nil {
				return nil, ErrFanoutAddShardsRequest
			}
			member := members[index]
			fields := []string{
				strconv.Itoa(index),
				v.FanoutID,
				v.RootRunID,
				v.WorkerName,
				strconv.FormatInt(v.ContractRevision, 10),
				v.SchemaID,
				codec,
				strconv.FormatInt(int64(v.ShardTotal), 10),
				strconv.FormatInt(seq, 10),
				execution,
				member.NodeIdentity,
				member.StartupID,
				strconv.FormatInt(member.HeartbeatRevision, 10),
				origin,
				base64.StdEncoding.EncodeToString(states[index].bytes),
			}
			keys = append(keys, shard)
			args = append(args, fields...)
			parts = append(parts, fields...)
		}
		batches = append(batches, &fanoutAddShardsBatchState{
			begun:        r,
			config:       r.config,
			payloadBytes: total,
			description: FanoutAddShardsBatchDescription{
				FanoutID:           v.FanoutID,
				SnapshotID:         v.SnapshotID,
				Offset:             int32(offset),
				Count:              int32(end - offset),
				ShardTotal:         v.ShardTotal,
				PreparedDeadlineAt: v.PreparedDeadlineAt,
				Keys:               keys,
				Arguments:          args,
			},
		})
	}
	// 所有批次携带完整计划的同一摘要，不能各自使用一份替换目标或正文后的局部核对依据。
	digest := framedJobDigest(parts...)
	planDigest := hex.EncodeToString(digest[:])
	for _, batch := range batches {
		batch.description.PlanDigest = planDigest
	}
	return &FanoutAddShardsRequest{state: &fanoutAddShardsRequestState{
		description: FanoutAddShardsRequestDescription{
			Qualifier:          v.Qualifier,
			Namespace:          v.Namespace,
			Bucket:             v.Bucket,
			FanoutID:           v.FanoutID,
			RootRunID:          v.RootRunID,
			SnapshotID:         v.SnapshotID,
			WorkerName:         v.WorkerName,
			ContractRevision:   v.ContractRevision,
			SchemaID:           v.SchemaID,
			WireCodec:          v.WireCodec,
			OriginExecutorID:   origin,
			ShardTotal:         v.ShardTotal,
			BatchSize:          r.config.FanoutDeliveryBatchSize,
			BatchCount:         int32(batchCount),
			PayloadBytes:       total,
			PreparedDeadlineAt: v.PreparedDeadlineAt,
			PlanDigest:         planDigest,
		},
		batches: batches,
	}}, nil
}

// fanoutShardPlanDigestHeader 业务作用：使用同一准备身份为首建与接续复算冻结原完整分片计划的摘要前缀。
// 参数说明：
// - begin：持久提交所对应的原始有序参数和布局身份。
// - origin：初次创建分片的原普通执行者。
// - token：该执行者原开始创建前取得的普通根 fence。
// 返回：供调用者按原物理顺序追加分片字段的独立摘要材料，不形成任何持久写资格。
func (s *runtimeProfileState) fanoutShardPlanDigestHeader(begin FanoutBeginRequestDescription, origin string, token int64) []string {
	parts := []string{
		"fanout_shard_plan",
		begin.Qualifier,
		begin.Namespace,
		origin,
		strconv.FormatInt(token, 10),
		strconv.FormatInt(begin.PreparedDeadlineAt, 10),
		s.layout.description.Fingerprint,
		s.description.Fingerprint,
	}
	return append(parts, begin.Arguments[:]...)
}

// Description 业务作用：显式交付完整分片计划的原身份、预算及批次规模，不隐式展开参数正文。
// 参数说明: 无。
// 返回：独立标量快照；空计划拒绝。计划摘要用于核对冻结材料，不证明持久分片已经存在或当前允许发布。
func (r *FanoutAddShardsRequest) Description() (FanoutAddShardsRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutAddShardsRequestDescription{}, ErrFanoutAddShardsRequest
	}
	return r.state.description, nil
}

// Batch 业务作用：交付计划内已经冻结的一个有界批次，禁止调用方用任意offset重排目标或拆换参数。
// 参数说明：
// - index：从零开始的原计划批次编号，必须小于BatchCount。
// 返回：共享原只读批次材料的独立句柄；空计划或越界拒绝，不访问Redis或重新编码正文。
func (r *FanoutAddShardsRequest) Batch(index int) (*FanoutAddShardsBatch, error) {
	if r == nil || r.state == nil || index < 0 || index >= len(r.state.batches) {
		return nil, ErrFanoutAddShardsRequest
	}
	return &FanoutAddShardsBatch{state: r.state.batches[index]}, nil
}

// Description 业务作用：显式交付单批原根键、分片键及共同参数的独立副本，供宿主核对有序发布材料。
// 参数说明: 无。
// 返回：标量及独立Keys/Arguments切片；修改副本不改变原批次，空句柄拒绝。本入口不授予当前创建权或证明先前批次成功。
func (b *FanoutAddShardsBatch) Description() (FanoutAddShardsBatchDescription, error) {
	if b == nil || b.state == nil {
		return FanoutAddShardsBatchDescription{}, ErrFanoutAddShardsRequest
	}
	v := b.state.description
	v.Keys = append([]string(nil), v.Keys...)
	v.Arguments = append([]string(nil), v.Arguments...)
	return v, nil
}

// String 业务作用：默认格式化不展开完整分片参数、目标成员或根身份。
// 参数说明: 无。
// 返回：固定计划类别，不访问Redis。
func (r FanoutAddShardsRequest) String() string {
	return "job.FanoutAddShardsRequest"
}

// GoString 业务作用：详细格式化仍保持完整分片计划私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutAddShardsRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动交付分片参数或原快照材料。
// 参数说明: 无。
// 返回：固定字符串属性，不形成发布许可。
func (r FanoutAddShardsRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}

// String 业务作用：默认格式化不展开批次参数、目标或执行稳定身份。
// 参数说明: 无。
// 返回：固定批次类别，不发送命令。
func (b FanoutAddShardsBatch) String() string {
	return "job.FanoutAddShardsBatch"
}

// GoString 业务作用：详细格式化仍保持单批发布材料私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (b FanoutAddShardsBatch) GoString() string {
	return b.String()
}

// LogValue 业务作用：结构日志不隐式记录任何分片正文、目标成员或摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不代表持久发布或业务执行已经发生。
func (b FanoutAddShardsBatch) LogValue() slog.Value {
	return slog.StringValue(b.String())
}
