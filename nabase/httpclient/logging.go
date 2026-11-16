package httpclient

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var httpLogger = nalog.For("nabase.httpclient")

// observe 业务作用：以固定有限事件域记录HTTP控制拒绝、真实执行失败及恢复，不把用户目标或正文作为日志索引。
// 参数说明：
// - response：完整收到并关闭的响应；无完整事实时为nil。
// - err：终态错误或固定拒绝，日志只识别类别。
// 返回：必要的锁外限频事件；调用额度须由原调用保留到本方法真实退出，取消意图不升级为执行错误。
func (s *clientState) observe(response *Response, err error) {
	if errors.Is(err, ErrClosed) {
		if decision := s.stopping.Failure(); decision.Emit {
			httpLogger.Warn("HTTP client admission refused", "client_id", s.id, "reason", "stopped", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if errors.Is(err, ErrBusy) {
		if decision := s.busy.Failure(); decision.Emit {
			httpLogger.Warn("HTTP client capacity refused", "client_id", s.id, "reason", "capacity", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if err == nil {
		for index := range s.failures {
			if decision := s.failures[index].Recovery(); decision.Emit {
				httpLogger.Info("HTTP call outcome recovered", "client_id", s.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		httpLogger.Info("HTTP call completed", "client_id", s.id, "status", response.StatusCode)
		return
	}
	index, reason, level := 13, "abnormal", slog.LevelError
	switch {
	case errors.Is(err, ErrBodyClose):
		index, reason = 12, "body_close"
	case errors.Is(err, context.Canceled):
		index, reason, level = 1, "canceled", slog.LevelWarn
	case errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 2, "deadline", slog.LevelWarn
	case errors.Is(err, ErrContext), errors.Is(err, ErrRequest):
		index, reason, level = 0, "input", slog.LevelWarn
	case errors.Is(err, ErrDiscoveryDisabled):
		index, reason, level = 3, "discovery_disabled", slog.LevelWarn
	case errors.Is(err, ErrAdmission):
		index, reason, level = 17, "discovery_admission", slog.LevelWarn
		if errors.Is(err, ErrTransport) {
			index, reason, level = 18, "discovery_submission", slog.LevelError
		}
	case errors.Is(err, ErrDiscovery):
		index, reason = 4, "discovery"
	case errors.Is(err, ErrNoInstances):
		index, reason, level = 5, "no_instances", slog.LevelWarn
	case errors.Is(err, ErrServiceCapacity):
		index, reason, level = 6, "service_capacity", slog.LevelWarn
	case errors.Is(err, ErrTransport):
		index, reason = 7, "transport"
	case errors.Is(err, ErrResponseLimit):
		index, reason, level = 8, "response_limit", slog.LevelWarn
	case errors.Is(err, ErrStatus):
		index, reason, level = 9, "status_rejected", slog.LevelWarn
		if response != nil && response.StatusCode >= 500 {
			index, reason, level = 10, "status_server", slog.LevelError
		}
	case errors.Is(err, ErrResponse):
		index, reason = 11, "response"
	case errors.Is(err, ErrEncode):
		index, reason = 14, "encode"
	case errors.Is(err, ErrDecode):
		index, reason = 15, "decode"
	case errors.Is(err, ErrEmptyResponse):
		index, reason, level = 16, "empty_response", slog.LevelWarn
	}
	status := 0
	if response != nil {
		status = response.StatusCode
	}
	if decision := s.failures[index].Failure(); decision.Emit {
		httpLogger.Log(context.Background(), level, "HTTP call refused or failed", "client_id", s.id, "reason", reason, "status", status, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeCapacityRecovery 业务作用：只在真实取得调用额度后报告容量恢复，恢复日志仍属于本次额度责任。
// 参数说明: 无。
// 返回：锁外恢复事件或静默；不执行HTTP或提前释放额度。
func (s *clientState) observeCapacityRecovery() {
	if decision := s.busy.Recovery(); decision.Emit {
		httpLogger.Info("HTTP client capacity recovered", "client_id", s.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
