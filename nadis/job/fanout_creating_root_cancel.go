package job

import (
	"context"
	"strconv"
)

// FinishFanoutCreatingRootCancel 业务作用：以原真实准备及完整创建选择完成已移交的创建态普通根，不伪造尚未建立的普通等待权威。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原预算，覆盖当前桶证明、父根写入、解释、defer及日志。
// - request：同私有来源及完整配置的真实最终取消桶确认冻结的普通根结果请求。
// - beginning：原FanoutBeginRequest，传递真实Prepare确认、普通合同/owner/token、快照、创建截止及显式失败策略。
// 返回：完整FANOUT_CREATING收尾及至多100项队首交接，或同原意图严格采用；创建部分发布、任何等待转换意图、来源或当前权威不符确定拒绝。普通根已发后的异常整体Unknown并先保护Node，不补发布、推断缺席责任、清除旧未知、标记对账或证明旧Handler已退出。
func (p *RuntimeProfile) FinishFanoutCreatingRootCancel(ctx context.Context, request *FanoutRootCancelRequest, beginning *FanoutBeginRequest) (*FanoutRootCancelResult, error) {
	return p.finishFanoutRootCancel(ctx, request, nil, beginning)
}

// fanoutCreatingRootCancelPlan 业务作用：把原创建准备权威封装为同槽收尾控制材料，固定创建截止且不给缺席的等待提交字段编造值。
// 参数说明：
// - request：已校验同根的普通取消结果及六个固定坐标。
// - beginning：原私有Begin选择，包含真实Prepare确认和普通声明。
// 返回：九键及三十七项控制材料，等待/commit证据位置为空并由创建态Lua要求持久字段缺席；非法派生整体拒绝，不访问Redis或读取新时钟。
func (s *runtimeProfileState) fanoutCreatingRootCancelPlan(request *fanoutRootCancelRequestState, beginning *fanoutBeginRequestState) ([]string, []any, error) {
	return s.fanoutCreatingRootCancelControl(request.description.Keys, request.description.Arguments, beginning)
}

// fanoutCreatingRootCancelControl 业务作用：复用普通创建根的原Prepare坐标及固定创建截止，不依赖某一种桶取消证明的私有结构。
// 参数说明：
// - ordinaryKeys：真实私有普通根请求的六个原坐标。
// - ordinaryArgs：原显式普通根结果及十一项业务参数。
// - beginning：同私有来源及完整配置的原Begin选择，保留真实Prepare及普通声明。
// 返回：九键及三十七项控制材料；等待及commit位置保持空，派生失败拒绝，不访问Redis或重新计时。
func (s *runtimeProfileState) fanoutCreatingRootCancelControl(ordinaryKeys [6]string, ordinaryArgs [11]string, beginning *fanoutBeginRequestState) ([]string, []any, error) {
	preparedKeys, preparedArgs, err := s.fanoutRootPreparePlan(beginning.prepared)
	if err != nil {
		return nil, nil, ErrFanoutRootCancelRequest
	}
	keys := append([]string{}, ordinaryKeys[:]...)
	keys = append(keys, preparedKeys[3], preparedKeys[5], preparedKeys[1])
	args := make([]any, 0, 37)
	for _, value := range ordinaryArgs {
		args = append(args, value)
	}
	deadline := strconv.FormatInt(beginning.description.PreparedDeadlineAt, 10)
	args = append(args,
		"",
		deadline,
		"",
		"",
		"",
		"",
		deadline,
	)
	args = append(args, preparedArgs...)
	args = append(args, strconv.FormatInt(beginning.config.ClockDriftAllowanceMillis, 10))
	return keys, args, nil
}
