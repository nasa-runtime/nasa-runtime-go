package job

import (
	"context"
	"errors"
	"log/slog"
)

var (
	ErrFanoutAcceptRootRequest      = errors.New("nadis/job: fanout accept root verification request rejected")
	ErrFanoutAcceptRootChanged      = errors.New("nadis/job: fanout accept root proof changed")
	ErrFanoutAcceptRootVerification = errors.New("nadis/job: fanout accept root verification unavailable")
	ErrFanoutAcceptRootRejected     = errors.New("nadis/job: fanout accept root verification refused")
)

type FanoutAcceptRootVerificationDescription struct {
	Root                 FanoutRootWaitingResultDescription
	RequestIntentDigest  string
	ProofDigest          string
	BucketDeliveryCursor int32
	CommittedAt          int64
}

type FanoutAcceptRootVerification struct {
	request     *fanoutAcceptRequestState
	proof       *FanoutDeliveryRootProofRecord
	description *FanoutAcceptRootVerificationDescription
}

// VerifyFanoutAcceptRoot 业务作用：从同私有原请求重新核对当前桶合同，再只读复验普通根完整等待责任，不将历史证明变成可复用执行权。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的同次预算，Source覆盖真实I/O、完整解释与终态日志。
// - request：真实同私有Keyspace及完整运行配置的原接收请求，调用期间不得并发替换输入wrapper。
// - proof：绑定同一request私有state的真实历史读记录，公开描述或另一份相同请求不能代替。
// 返回：完整当前ADOPTED观察或保留有限code的确定拒绝；证明变化、来源、协议或回复不明确整体拒绝。只读不转换根、不接收执行、不制造或清除Unknown，实际接收仍须同次刷新当前目标与消息等全部权威。
func (p *RuntimeProfile) VerifyFanoutAcceptRoot(ctx context.Context, request *FanoutAcceptRequest, proof *FanoutDeliveryRootProofRecord) (result *FanoutAcceptRootVerification, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 必须沿原私有请求和原读记录关联，公开自洽材料或另一来源不能指定当前普通根校验坐标。
	if request == nil || request.state == nil || proof == nil || proof.request != request.state || proof.material == "" ||
		request.state.notification.keyspace != s.layout.keyspace || request.state.notification.config != s.description.Config {
		return nil, ErrFanoutAcceptRootRequest
	}
	r := request.state
	original := *proof
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutAcceptRoot(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 总期限结束不表示底层读取和日志已结束，额度只在完整真实退出之后归还。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutAcceptRootVerification
		}
		s.observeFanoutAcceptRoot(result, err)
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutAcceptRootVerification
		}
		return nil, err
	}
	fresh, readErr := s.readFanoutDeliveryRootProof(ctx, r, false)
	if readErr != nil {
		completed = true
		return nil, readErr
	}
	// 已知历史不能覆盖当前缺席或变化；游标可以合法前进，但不能把较早发布状态当成当前合同。
	if fresh == nil || fresh.material != original.material || fresh.description.ProofDigest != original.description.ProofDigest ||
		fresh.description.RootAttempt != original.description.RootAttempt || fresh.description.CommittedAt != original.description.CommittedAt ||
		fresh.description.CompletionID != original.description.CompletionID || fresh.description.DeliveryCursor < original.description.DeliveryCursor {
		completed = true
		return nil, ErrFanoutAcceptRootChanged
	}
	result, err = s.verifyFanoutAcceptOrdinary(ctx, r, fresh)
	completed = true
	return result, err
}

// verifyFanoutAcceptOrdinary 业务作用：在已持Source且重新读到原桶证明后复验当前普通根，供只读观察和同次持久接收共用。
// 参数说明：
// - ctx：原调用的同次有界预算，不重新取得期限。
// - r：入口已固定的同私有来源接收请求。
// - fresh：本次重新核对的完整原桶证明，不能使用未经当前读取的公开材料。
// 返回：完整只读ADOPTED或固定拒绝，不自行取得Source或输出日志，不转换创建态、接收或清除未决。
func (s *runtimeProfileState) verifyFanoutAcceptOrdinary(ctx context.Context, r *fanoutAcceptRequestState, fresh *FanoutDeliveryRootProofRecord) (*FanoutAcceptRootVerification, error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if fresh.native != nil {
		return s.verifyNativeFanoutWait(ctx, r, fresh)
	}
	keys := append([]string{}, fresh.description.Keys[:]...)
	args := make([]any, 0, len(fresh.description.Arguments))
	for _, value := range fresh.description.Arguments {
		args = append(args, value)
	}
	// 前缀强制当前WAITING_CHILDREN，同脚本只能进入原只读采用分支，创建态绝不能被验证入口重新转换。
	raw, read, rootErr := s.layout.source.evalFanoutRead(ctx, verifyFanoutDeliveryRootScript, keys, args...)
	if err := s.layout.source.fanoutReadError(ctx, read, rootErr, ErrFanoutAcceptRootVerification); err != nil {
		return nil, err
	}
	deadline, _ := runRecordInteger(fresh.description.Arguments[12])
	root, parseErr := parseFanoutRootWaitingReply(raw, deadline, s.description.Config.FanoutMaxWaitMillis, s.description.Config.ClockDriftAllowanceMillis)
	if parseErr == ErrFanoutRootWaitingRejected && root != nil && root.description != nil {
		return &FanoutAcceptRootVerification{
			description: &FanoutAcceptRootVerificationDescription{
				Root: *root.description,
			},
		}, ErrFanoutAcceptRootRejected
	}
	// 只读前缀只能产生ADOPTED；OK属于写入路径的回复，未知或半回执也不能成为当前验证证据。
	if parseErr != nil || root == nil || root.description == nil || root.description.Code != FanoutRootWaitingAdopted {
		return nil, ErrFanoutAcceptRootVerification
	}
	return &FanoutAcceptRootVerification{
		request: r,
		proof:   fresh,
		description: &FanoutAcceptRootVerificationDescription{
			Root:                 *root.description,
			RequestIntentDigest:  r.description.IntentDigest,
			ProofDigest:          fresh.description.ProofDigest,
			BucketDeliveryCursor: fresh.description.DeliveryCursor,
			CommittedAt:          fresh.description.CommittedAt,
		},
	}, nil
}

// Description 业务作用：显式交付本次普通根只读观察与原请求关联，不授予后续可无限复用的接收权。
// 参数说明: 无。
// 返回：独立完整值；确定拒绝仅含Root code，空句柄拒绝。成功保持原固定截止和本次Redis时刻，不清旧Unknown。
func (v *FanoutAcceptRootVerification) Description() (FanoutAcceptRootVerificationDescription, error) {
	if v == nil || v.description == nil {
		return FanoutAcceptRootVerificationDescription{}, ErrFanoutAcceptRootVerification
	}
	return *v.description, nil
}

// String 业务作用：默认格式化保持原根合同与接收请求关联私有。
// 参数说明: 无。
// 返回：固定验证观察类别，不进行接收或执行。
func (v FanoutAcceptRootVerification) String() string {
	return "job.FanoutAcceptRootVerification"
}

// GoString 业务作用：详细格式化不展开历史证明或当前普通根事实。
// 参数说明: 无。
// 返回：固定观察类别。
func (v FanoutAcceptRootVerification) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构日志不自动记录原根、令牌或目标身份。
// 参数说明: 无。
// 返回：固定字符串属性，不改变任何持久权威。
func (v FanoutAcceptRootVerification) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
