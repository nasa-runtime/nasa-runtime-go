package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

var (
	ErrFanoutAcceptTargetRequest      = errors.New("nadis/job: fanout accept target request rejected")
	ErrFanoutAcceptTargetVerification = errors.New("nadis/job: fanout accept target verification unavailable")
	ErrFanoutAcceptTargetInactive     = errors.New("nadis/job: fanout accept target inactive")
	ErrFanoutAcceptTargetStale        = errors.New("nadis/job: fanout accept target superseded")
	ErrFanoutAcceptTargetHeartbeat    = errors.New("nadis/job: fanout accept target heartbeat regressed")
	ErrFanoutAcceptTargetRetention    = errors.New("nadis/job: fanout accept target retention insufficient")
)

//go:embed lua/verify_fanout_accept_target.lua
var verifyFanoutAcceptTargetTail string

// 同一原子registry观察只使用一份规范TIME，候选选择与明确目标不能依赖两份不同的时钟解释。
const fanoutAcceptTargetPrefix = `
if #KEYS ~= 6 or (#ARGV ~= 13 and #ARGV ~= 14 and #ARGV ~= 15 and #ARGV ~= 17)
        or (#ARGV == 14 and (ARGV[14] ~= 'REASSIGN_TARGET' or ARGV[12] ~= '' or ARGV[13] ~= ''))
        or (#ARGV == 15 and not ((ARGV[14] == 'EXISTING_LEASE' and ARGV[15] == ARGV[8])
            or (ARGV[14] == 'REASSIGN_TARGET_LOST' and ARGV[12] == '' and ARGV[13] == ''
                and #ARGV[15] <= 257 and ARGV[15] ~= ARGV[7]
                and string.match(ARGV[15], '^[A-Za-z0-9][A-Za-z0-9._-]*:[A-Za-z0-9][A-Za-z0-9._-]*$'))))
        or (#ARGV == 17 and (ARGV[14] ~= 'REASSIGN_CAPACITY' or ARGV[12] ~= '' or ARGV[13] ~= ''
            or #ARGV[15] > 257 or ARGV[15] == ARGV[7]
            or not string.match(ARGV[15], '^[A-Za-z0-9][A-Za-z0-9._-]*:[A-Za-z0-9][A-Za-z0-9._-]*$')
            or #ARGV[16] > 128 or not string.match(ARGV[16], '^[A-Za-z0-9][A-Za-z0-9._:%-]*$'))) then
    return {'LIMIT'}
end
local maximum = 9007199254740991
local stamp = redis.call('TIME')
if type(stamp) ~= 'table' or #stamp ~= 2 then
    return {'CLOCK_MISMATCH'}
end

-- component 业务作用：兼容Redis原生文本与数值TIME组件，同时拒绝小数、符号文本和无限工作量。
-- 参数说明：
-- - value：当前Redis实现返回的单个TIME组件。
-- - limit：文本组件允许的最大字节数。
-- - padded：微秒组件允许原生零填充，秒组件保持规范十进制。
-- 返回：非负精确整数；其它类型、非法文本或非整数返回nil，不截断或补值。
local function component(value, limit, padded)
    if type(value) == 'string' then
        if #value == 0 or #value > limit or not string.match(value, '^[0-9]+$')
                or (not padded and #value > 1 and string.sub(value, 1, 1) == '0') then
            return nil
        end
        value = tonumber(value)
    elseif type(value) ~= 'number' then
        return nil
    end
    if not value or value < 0 or value % 1 ~= 0 then
        return nil
    end
    return value
end
local seconds, micros = component(stamp[1], 13, false), component(stamp[2], 6, true)
if not seconds or not micros or micros >= 1000000 then
    return {'CLOCK_MISMATCH'}
end
local registryNow = seconds * 1000 + math.floor(micros / 1000)
if registryNow <= 0 or registryNow > maximum or registryNow % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local nativeCall = redis.call

-- registryCall 业务作用：让完整候选与明确目标共享同一份已验证时刻，其它只读命令保持原语义。
-- 参数说明：
-- - command：原只读Redis命令。
-- - ...：原命令的完整键和参数。
-- 返回：TIME返回固定原组件，其它命令交付原回复，不写入或延长权威。
local function registryCall(command, ...)
    if command == 'TIME' then
        return stamp
    end
    return nativeCall(command, ...)
end
local redis = {call = registryCall}

-- currentMembers 业务作用：按完整候选预算和原合同规则选择每个Node最高修订的唯一当前Startup。
-- 参数说明: 无。
-- 返回：原完整只读选择回复或固定拒绝，不发布成员或根。
local function currentMembers()
`

var verifyFanoutAcceptTargetScript = fanoutAcceptTargetPrefix + fanoutSnapshotScript + "\nend\n" + verifyFanoutAcceptTargetTail

type FanoutAcceptTargetVerificationDescription struct {
	Member                    ExecutorMember
	RedisNow                  int64
	ValidUntil                int64
	HeartbeatAt               int64
	Capacity                  int32
	Inflight                  int32
	CapabilityDigest          string
	RequestIntentDigest       string
	ExpectedHeartbeatRevision int64
	Keys                      [6]string
}

type FanoutAcceptTargetVerification struct {
	request     *fanoutAcceptRequestState
	description FanoutAcceptTargetVerificationDescription
}

// VerifyFanoutAcceptTarget 业务作用：只读复验原明确目标的完整当前登记和同Node唯一启动资格，不把本地声明或历史修订当成接收权。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的同次总预算，Source覆盖完整选择、解析与终态日志。
// - request：同私有Keyspace及完整运行配置的真实原接收请求，调用期间不得并发替换wrapper。
// 返回：有界当前成员、registry时刻和最早有效截止；旧Startup、未就绪、修订回退、合同、候选完整性或存储时钟异常整体拒绝。不写marker、续心跳、取得业务permit、接收执行或清除旧Unknown；Handler存在与最终桶裁决仍须独立成立。
func (p *RuntimeProfile) VerifyFanoutAcceptTarget(ctx context.Context, request *FanoutAcceptRequest) (result *FanoutAcceptTargetVerification, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 外来或公开同形材料不能指定当前registry坐标，必须沿真实本地声明和原请求私有来源。
	if request == nil || request.state == nil || request.state.notification.keyspace != s.layout.keyspace || request.state.notification.config != s.description.Config {
		return nil, ErrFanoutAcceptTargetRequest
	}
	r := request.state
	plan, planErr := s.fanoutSnapshotPlan(&ExecutorDeclaration{state: r.notification.receiver}, r.description.WireCodec)
	if planErr != nil {
		return nil, ErrFanoutAcceptTargetRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutAcceptTarget(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 等待取消不能释放仍在选择候选、解释回复或输出日志的真实调用额度。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutAcceptTargetVerification
		}
		s.observeFanoutAcceptTarget(err)
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutAcceptTargetVerification
		}
		return nil, err
	}
	result, err = s.verifyFanoutAcceptTarget(ctx, r, plan)
	completed = true
	return result, err
}

// verifyFanoutAcceptTarget 业务作用：在已持Source及已确认marker的同次调用内执行完整registry只读门禁，供当前目标观察及最终接收共用。
// 参数说明：
// - ctx：同次有界总期限。
// - request：入口已固定的原私有请求。
// - plan：从本地真实声明冻结的完整候选与Worker合同。
// 返回：完整当前目标观察或固定只读错误，不自行取得额度、输出日志或制造Unknown。
func (s *runtimeProfileState) verifyFanoutAcceptTarget(ctx context.Context, request *fanoutAcceptRequestState, plan fanoutSnapshotPlan) (*FanoutAcceptTargetVerification, error) {
	return s.verifyFanoutCurrentTarget(ctx, request, plan, false)
}

// verifyFanoutCurrentTarget 业务作用：以完整当前选举区分新接收资格与原RUNNING租约的排干资格，排干不发布新工作。
// 参数说明：
// - ctx：仍受原窗口约束的同次有界期限。
// - request：原私有接收链，目标不能由公开材料替换。
// - plan：原声明冻结的完整合同及候选预算。
// - existingLease：仅原owner续租路径允许DRAINING目标继续已有责任，并把所有兼容存活Startup纳入唯一性裁决。
// 返回：原明确目标的当前观察或固定拒绝；不写状态、不续心跳、不产生持久Unknown。
func (s *runtimeProfileState) verifyFanoutCurrentTarget(ctx context.Context, request *fanoutAcceptRequestState, plan fanoutSnapshotPlan, existingLease bool) (*FanoutAcceptTargetVerification, error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	r := request.notification.receiver
	d := r.description
	keys := append([]string{}, plan.keys...)
	keys = append(keys, r.keys[1], r.keys[5])
	args := append([]any{}, plan.args...)
	args = append(args, d.Identity.NodeIdentity, d.Identity.ExecutorID, d.Identity.StartupID, d.Identity.ApplicationName,
		strconv.FormatInt(request.description.TargetHeartbeatRevision, 10), d.WireCodecs, d.CanonicalDigest,
	)
	if existingLease {
		args = append(args, "EXISTING_LEASE", d.Identity.ExecutorID)
	}
	raw, readErr := s.layout.source.client.Eval(ctx, verifyFanoutAcceptTargetScript, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if readErr != nil {
		return nil, ErrFanoutAcceptTargetVerification
	}
	return parseFanoutAcceptTarget(raw, request, keys)
}

// parseFanoutAcceptTarget 业务作用：整体解释十四项有界目标观察及原请求身份，畸形回复不能冒充当前登记证明。
// 参数说明：
// - raw：一次真实只读脚本回复，不执行动态对象方法。
// - request：入口已固定的同私有请求。
// - keys：本次从本Keyspace重派生的六registry坐标。
// 返回：完整不可变目标观察或固定拒绝，无部分成员；观察不是跨槽事务或可复用的执行许可。
func parseFanoutAcceptTarget(raw any, request *fanoutAcceptRequestState, keys []string) (*FanoutAcceptTargetVerification, error) {
	if len(keys) != 6 {
		return nil, ErrFanoutAcceptTargetVerification
	}
	d := request.description.Notification.Receiver
	member := ExecutorMember{
		NodeIdentity:      d.Identity.NodeIdentity,
		ExecutorID:        d.Identity.ExecutorID,
		StartupID:         d.Identity.StartupID,
		ApplicationName:   d.Identity.ApplicationName,
		HeartbeatRevision: request.description.TargetHeartbeatRevision,
	}
	description, err := parseFanoutTargetEvidence(raw, member)
	if err != nil {
		return nil, err
	}
	description.RequestIntentDigest = request.description.IntentDigest
	copy(description.Keys[:], keys)
	return &FanoutAcceptTargetVerification{
		request:     request,
		description: *description,
	}, nil
}

// parseFanoutTargetEvidence 业务作用：统一复验当前执行器身份、心跳下限和最早可用截止。
// 参数说明：
// - raw：当前 registry 只读复验的完整响应。
// - expected：本次调用冻结的目标、启动身份和最低心跳修订。
// 返回：当前有效目标与控制事实，或固定拒绝。接收与改派仍需各自的原桶复验。
func parseFanoutTargetEvidence(raw any, expected ExecutorMember) (*FanoutAcceptTargetVerificationDescription, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 14 {
		return nil, ErrFanoutAcceptTargetVerification
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutAcceptTargetVerification
	}
	if name != "OK" {
		if len(fields) != 1 {
			return nil, ErrFanoutAcceptTargetVerification
		}
		switch name {
		case "NOT_ACTIVE":
			return nil, ErrFanoutAcceptTargetInactive
		case "STALE_TARGET":
			return nil, ErrFanoutAcceptTargetStale
		case "HEARTBEAT_REGRESSION":
			return nil, ErrFanoutAcceptTargetHeartbeat
		case "RETENTION_LIMIT":
			return nil, ErrFanoutAcceptTargetRetention
		case "CONTRACT_MISMATCH":
			return nil, ErrFanoutSnapshotContract
		case "STORAGE_MISMATCH", "LIMIT":
			return nil, ErrFanoutSnapshotStorage
		case "CLOCK_MISMATCH":
			return nil, ErrFanoutSnapshotClock
		case "CANDIDATE_LIMIT":
			return nil, ErrFanoutSnapshotLimit
		case "AMBIGUOUS_NODE":
			return nil, ErrFanoutSnapshotAmbiguous
		}
		return nil, ErrFanoutAcceptTargetVerification
	}
	if len(fields) != 14 {
		return nil, ErrFanoutAcceptTargetVerification
	}
	limits := [14]int{2, 16, 16, 16, 16, 16, 257, 386, 128, 128, 128, 64, 16, 64}
	var text [14]string
	for i, value := range fields {
		value, ok := value.(string)
		if !ok || value == "" || len(value) > limits[i] {
			return nil, ErrFanoutAcceptTargetVerification
		}
		text[i] = value
	}
	var numbers [14]int64
	for _, i := range []int{1, 2, 3, 4, 5, 12} {
		value, err := runRecordInteger(text[i])
		if err != nil || value == 0 && i != 5 {
			return nil, ErrFanoutAcceptTargetVerification
		}
		numbers[i] = value
	}
	if text[6] != expected.NodeIdentity || text[7] != expected.ExecutorID || text[8] != expected.StartupID || text[9] != expected.ApplicationName ||
		!canonicalName(text[10]) || !snapshotDigestText(text[11]) || !snapshotDigestText(text[13]) ||
		numbers[2] <= numbers[1] || numbers[3] > numbers[1] || numbers[4] > 2147483647 || numbers[5] > numbers[4] || numbers[12] < expected.HeartbeatRevision {
		return nil, ErrFanoutAcceptTargetVerification
	}
	return &FanoutAcceptTargetVerificationDescription{
		Member: ExecutorMember{
			NodeIdentity:         strings.Clone(text[6]),
			ExecutorID:           strings.Clone(text[7]),
			StartupID:            strings.Clone(text[8]),
			ApplicationName:      strings.Clone(text[9]),
			Runtime:              strings.Clone(text[10]),
			ImplementationDigest: strings.Clone(text[11]),
			HeartbeatRevision:    numbers[12],
		},
		RedisNow:                  numbers[1],
		ValidUntil:                numbers[2],
		HeartbeatAt:               numbers[3],
		Capacity:                  int32(numbers[4]),
		Inflight:                  int32(numbers[5]),
		CapabilityDigest:          strings.Clone(text[13]),
		ExpectedHeartbeatRevision: expected.HeartbeatRevision,
	}, nil
}

// Description 业务作用：显式交付本次目标登记及有限有效期的完整值副本，不把容量观察当成本地业务permit。
// 参数说明: 无。
// 返回：独立成员与六键数组；空句柄拒绝，历史观察不证明当前Handler、节点准入和最终分片状态仍允许接收。
func (v *FanoutAcceptTargetVerification) Description() (FanoutAcceptTargetVerificationDescription, error) {
	if v == nil || v.request == nil {
		return FanoutAcceptTargetVerificationDescription{}, ErrFanoutAcceptTargetVerification
	}
	return v.description, nil
}

// String 业务作用：默认格式化保持执行器和接收请求身份私有。
// 参数说明: 无。
// 返回：固定目标观察类别，不进行接收或执行。
func (v FanoutAcceptTargetVerification) String() string {
	return "job.FanoutAcceptTargetVerification"
}

// GoString 业务作用：详细格式化不展开registry坐标、成员或有效期。
// 参数说明: 无。
// 返回：固定观察类别。
func (v FanoutAcceptTargetVerification) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构日志不自动记录原目标、合同或修订身份。
// 参数说明: 无。
// 返回：固定字符串属性，不改变任何节点或分片权威。
func (v FanoutAcceptTargetVerification) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
