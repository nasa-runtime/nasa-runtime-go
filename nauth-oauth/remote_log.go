package oauth

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var remoteLogger = nalog.For("nauth-oauth")
var remotePlanFault nalog.EventGate

type remoteFaults [6]nalog.EventGate

// observeRemotePlan 业务作用：以固定来源观察远程来源声明，不展开URL、host白名单或证书材料。
// 参数说明：
// - success：构造已经正常交付完整来源。
// 返回：声明拒绝WARN，随后有效声明INFO并保留抑制数，不初始化或关闭全局日志。
func observeRemotePlan(success bool) {
	if !success {
		if event := remotePlanFault.Failure(); event.Emit {
			remoteLogger.Warn("remote JWKS source declaration rejected", "operation", "key_source_prepare", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
		return
	}
	if event := remotePlanFault.Recovery(); event.Emit {
		remoteLogger.Info("remote JWKS source declaration accepted", "operation", "key_source_prepare_recovered", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}

// observe 业务作用：在有限六类中记录真实拉取或拒绝，不让远端URL、正文和底层错误进入诊断。
// 参数说明：
// - ctx：调用者显式日志任务关联，值不交给原生HTTP传输。
// - err：组件固定结果，nil只表示完整正文与密钥结构已经通过。
// - bytes：已完整接收的正文规模，不是来源身份。
// - keys：通过完整校验的密钥数量，不展开kid或材料。
// 返回：取消INFO，期限/容量/关闭WARN，失败ERROR，后续成功及完成INFO；不持来源控制锁。
func (s *remoteKeySourceState) observe(ctx context.Context, err error, bytes, keys int) {
	if err == nil {
		for index := range s.faults {
			if event := s.faults[index].Recovery(); event.Emit {
				remoteLogger.InfoContext(ctx, "remote JWKS subsequent response validated", "operation", "key_fetch_recovered", "owner_id", s.id, "category", index, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
			}
		}
		remoteLogger.InfoContext(ctx, "remote JWKS response validated", "operation", "key_fetch_validated", "owner_id", s.id, "bytes", bytes, "keys", keys)
		return
	}
	index, reason, level := 5, "fetch_failed", slog.LevelError
	switch err {
	case context.Canceled:
		index, reason, level = 0, "canceled", slog.LevelInfo
	case ErrRemoteFetchTimedOut:
		index, reason, level = 1, "timed_out", slog.LevelWarn
	case ErrCapacity:
		index, reason, level = 2, "capacity", slog.LevelWarn
	case ErrRemoteSourceClosed:
		index, reason, level = 3, "closed", slog.LevelWarn
	case ErrRemoteSourceBusy:
		index, reason, level = 4, "busy", slog.LevelWarn
	}
	if event := s.faults[index].Failure(); event.Emit {
		remoteLogger.Log(ctx, level, "remote JWKS fetch rejected", "operation", "key_fetch_rejected", "owner_id", s.id, "reason", reason, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}

// String 业务作用：默认格式化不展开远程URL、host、TLS根或已取得密钥。
// 参数说明: 无。
// 返回：固定类型摘要，不执行网络或关闭动作。
func (s RemoteKeySource) String() string {
	return "oauth.RemoteKeySource"
}

// GoString 业务作用：详细格式化同样保持来源网络和材料合同私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s RemoteKeySource) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构化日志不遍历来源配置或传输字段。
// 参数说明: 无。
// 返回：固定摘要，不触发HTTP调用。
func (s RemoteKeySource) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// String 业务作用：默认格式化不展开公钥、kid或取得时间材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (f FetchedKeys) String() string {
	return "oauth.FetchedKeys"
}

// GoString 业务作用：详细格式化同样保留远程取得证据私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (f FetchedKeys) GoString() string {
	return f.String()
}

// LogValue 业务作用：结构化日志不遍历取得的公钥或时刻。
// 参数说明: 无。
// 返回：固定摘要，不延长任何后续新鲜度窗口。
func (f FetchedKeys) LogValue() slog.Value {
	return slog.StringValue(f.String())
}
