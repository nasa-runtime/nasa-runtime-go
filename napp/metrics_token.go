package napp

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"nasa/nalog"
	metricHTTP "nasa/nametrics-http"
)

var (
	ErrMetricsAccessTokenInput   = errors.New("napp: invalid metrics Bearer secret reference or context")
	ErrMetricsAccessTokenMissing = errors.New("napp: metrics Bearer secret is absent")
	metricsAccessTokenFaults     [7]nalog.EventGate
)

// MetricsAccessToken 业务作用：从当前配置绑定的同代材料构造固定Bearer验证资格，不扩大外部来源权限或降为匿名。
// 参数说明：
// - ctx：读取、校验与交付前的原预算，不抢占同步复制或日志。
// - reference：严格secret://ID引用，ID沿应用材料的有界ASCII分段语法，不裁剪、解码或按名称替代。
// 返回：只保留摘要和长度的验证资格；未绑定、代号不符、已销毁、缺失、非法或取消均拒绝，临时字节副本在日志与返回前清除。
func (s *ConfigSnapshot) MetricsAccessToken(ctx context.Context, reference string) (token *metricHTTP.AccessToken, err error) {
	version := uint64(0)
	defer func() {
		observeMetricsAccessToken(ctx, version, token != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrMetricsAccessTokenInput
	}
	if s == nil || s.version == 0 || s.resolution == nil || s.secrets == nil {
		// 未绑定材料的配置没有凭据读取权威，不能把缺少准备阶段解释为允许匿名访问。
		return nil, ErrConfigSecretBinding
	}
	// 在context执行宿主代码前固定配置与材料的原句柄，公开变量重赋不能切换本次凭据代际。
	frozen := *s
	secrets := *s.secrets
	frozen.secrets = &secrets
	version = frozen.version
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id, referenceValid := strings.CutPrefix(reference, "secret://")
	if !referenceValid || !validApplicationSecretID(id) {
		// 接线只消费本代集合的确切身份，env、file或provider协议不能在此取得新的读取权限。
		return nil, ErrMetricsAccessTokenInput
	}
	state := secrets.Snapshot()
	if state.Destroyed || state.Generation != frozen.version {
		// 身份相同不等于同代可用材料，拒绝销毁或错代状态，不能发布一个未验证的匿名出口。
		return nil, ErrConfigSecretBinding
	}
	material, found, err := frozen.CopySecret(metricsBorrowContext{Context: ctx}, id)
	// 副本由本调用独占；错误、取消和异常同样先清除材料，再执行终态日志或交付资格。
	defer clear(material)
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	if !found {
		// 本代缺席的材料不能用其它代际或匿名配置补位，原访问要求仍须成立。
		return nil, ErrMetricsAccessTokenMissing
	}
	prepared, err := metricHTTP.NewAccessTokenBytes(material)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return prepared, nil
}

// observeMetricsAccessToken 业务作用：记录同代Bearer材料准备及有限拒绝，不输出引用、身份、正文、摘要或外部错误。
// 参数说明：
// - ctx：原任务关联，空值使用后台context。
// - version：原配置期望版本，仅用于诊断关联。
// - completed：完整交付资格，失败不得显示为匿名可用。
// - err：原错误引用，仅比较固定哨兵，不执行外部错误方法。
// 返回：准备和恢复INFO，输入/缺失/期限WARN，绑定/读取/异常ERROR，正常取消INFO；日志不持材料存储锁。
func observeMetricsAccessToken(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range metricsAccessTokenFaults {
			if event := metricsAccessTokenFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Metrics Bearer material preparation recovered", "operation", "metrics_access_token_recovered", "version", version, "category", category, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
			}
		}
		applicationLogger.InfoContext(ctx, "Metrics Bearer material prepared", "operation", "metrics_access_token_prepared", "version", version)
		return
	}
	category, level, reason := 3, slog.LevelError, "source"
	switch err {
	case ErrMetricsAccessTokenInput, metricHTTP.ErrInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case ErrMetricsAccessTokenMissing:
		category, level, reason = 1, slog.LevelWarn, "missing"
	case ErrConfigSecretBinding:
		category, reason = 2, "binding"
	case context.Canceled:
		category, level, reason = 4, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 5, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 6, "abnormal_exit"
	}
	if event := metricsAccessTokenFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Metrics Bearer material preparation rejected", "operation", "metrics_access_token_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}
