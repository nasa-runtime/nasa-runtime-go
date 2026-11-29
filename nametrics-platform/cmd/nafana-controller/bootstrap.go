package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	configboot "nasa/config-boot"
	"nasa/naml"
)

var errBootstrap = errors.New("application configuration could not be loaded")

// loadConfiguration 业务作用：按应用主文件、profile、导入和 APP__ 覆盖取得一次独立启动配置。
// 参数说明：
// - ctx：本地来源、认证、远端首拉、装配和复验的生命周期。
// - filename：操作者指定的应用主配置文件。
// - env：启动时冻结的环境与结构覆盖来源。
// 返回：同一次装配的有效配置；进入平台前关闭所有配置连接和本地根句柄。
func loadConfiguration(ctx context.Context, filename string, env *naml.Environment) (*naml.Resolution, error) {
	directory, filename := filepath.Split(filepath.Clean(filename))
	if directory == "" {
		directory = "."
	}
	stem := strings.TrimSuffix(filename, filepath.Ext(filename))
	if stem == "" || stem == "." || stem == ".." {
		return nil, errBootstrap
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, errBootstrap
	}
	defer root.Close()
	loader, err := naml.NewFileConfigLoader(root, env, naml.FileConfigOptions{
		Source: naml.ProfileLoadOptions{
			Base: naml.FileInput{
				Path:   filename,
				Format: naml.YAMLSource,
			},
			Profile: naml.ProfileOptions{
				Pattern:  stem + "-{profile}",
				Optional: true,
			},
			Load: naml.SourceLoadOptions{
				Decode: naml.DecodeOptions{AllowLiteralKeys: true},
			},
		},
		ImportPolicy: naml.ImportPolicy{
			AllowFiles: true,
			AllowNacos: true,
		},
		Overlay: naml.OverlayOptions{AllowLiteralKeys: true},
		Resolve: naml.Options{
			AllowLiteralKeys:   true,
			PreserveUnresolved: true,
			Hints:              controlFieldHints(),
		},
	})
	if err != nil {
		return nil, errBootstrap
	}
	prepared, boot, err := configboot.PrepareNacos(ctx, loader)
	if err != nil {
		return nil, errBootstrap
	}
	if !boot.Enabled {
		loaded, err := prepared.FinishRemote(ctx, nil)
		if err != nil {
			return nil, errBootstrap
		}
		return loaded.Resolution(), nil
	}
	return loadNacosConfiguration(ctx, prepared, boot)
}

// loadNacosConfiguration 业务作用：使用原本地引导合同首拉并装配远端配置，防止导入接管启动身份和预算。
// 参数说明：
// - ctx：宿主控制器的原启动生命周期。
// - prepared：已经绑定本地证据及有序导入的原准备计划。
// - boot：同份本地证据授予的 Nacos 连接权威。
// 返回：实际首拉完成后的有效配置；超时、来源失效或 application 发生变化时拒绝。
func loadNacosConfiguration(ctx context.Context, prepared *naml.PreparedFileConfig, boot configboot.NacosBootstrap) (*naml.Resolution, error) {
	if err := boot.ValidateConnectionEnabled(); err != nil {
		return nil, errBootstrap
	}
	selected, err := prepared.SelectPresent(ctx, []string{"application"})
	if err != nil {
		return nil, errBootstrap
	}
	initial, initialPresent := selected.Values()["application"]
	budget := 30 * time.Second
	if initialPresent {
		application, ok := initial.(map[string]any)
		if !ok {
			return nil, errBootstrap
		}
		if limit, found := application["startup_timeout_ms"]; found {
			binder, _ := naml.NewBinder(naml.BindOptions{})
			var milliseconds uint64
			if _, err := binder.Bind(ctx, limit, &milliseconds); err != nil || milliseconds == 0 || milliseconds > 31_536_000_000 {
				return nil, errBootstrap
			}
			budget = time.Duration(milliseconds) * time.Millisecond
		}
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	var closeSession func()
	defer func() {
		if closeSession != nil {
			closeSession()
		}
	}()
	loaded, err := prepared.FinishRemote(ctx, func(ctx context.Context, plan *naml.ImportPlan) ([]naml.RemoteImportDocument, error) {
		// FinishRemote 复验原本地证据后才调用连接工厂，失效声明不能发出登录或查询。
		client, err := openNacosSession(ctx, boot)
		if err != nil {
			return nil, err
		}
		closeSession = client.Close
		read, err := configboot.NewNacosRPCImportSource(client, boot.ImportDefaults())
		if err != nil {
			return nil, err
		}
		return read(ctx, plan)
	})
	if err != nil {
		return nil, errBootstrap
	}
	resolution := loaded.Resolution()
	application, present, err := resolution.Lookup(ctx, "application")
	// 导入允许覆盖业务配置，但必须维持本地主文件和 profile 已冻结的应用启动合同。
	if err != nil || initialPresent != present || !reflect.DeepEqual(initial, application) {
		return nil, errBootstrap
	}
	return resolution, nil
}

// controlFieldHints 业务作用：为控制器支持的标量 APP__ 覆盖固定原生类型转换范围。
// 参数说明: 无。
// 返回：预算、启停及阈值的值类型提示；标识、地址及材料引用保持字符串。
func controlFieldHints() map[string]naml.ValueHint {
	hints := map[string]naml.ValueHint{
		"nacos.enabled":                  naml.ScalarHint,
		"application.startup_timeout_ms": naml.ScalarHint,
		"server.port":                    naml.ScalarHint,
	}
	const base = "grafana.observability."
	const provisioning = base + "provisioning."
	for _, key := range []string{
		"enabled", "prometheus.scrape.max_concurrent_requests", "prometheus.scrape.request_timeout_ms",
		"prometheus.remote_write.interval_ms", "prometheus.remote_write.request_timeout_ms", "prometheus.remote_write.queue_capacity",
		"prometheus.remote_write.max_batch_samples", "prometheus.remote_write.retry_max_attempts", "prometheus.remote_write.retry_backoff_ms",
		"prometheus.remote_write.shutdown_drain_timeout_ms",
	} {
		hints[base+key] = naml.ScalarHint
	}
	for _, key := range []string{
		"required", "reconcile_interval_ms", "request_timeout_ms", "lease_duration_ms",
		"prometheus.scrape_interval_ms", "prometheus.scrape_timeout_ms", "grafana.organization_id",
		"grafana.dashboards.interfaces", "grafana.dashboards.mapper", "grafana.dashboards.datasource", "grafana.dashboards.notifications",
		"grafana.alert_rules.enabled", "grafana.alert_rules.evaluation_interval_ms",
	} {
		hints[provisioning+key] = naml.ScalarHint
	}
	for _, rule := range []string{
		"error_rate", "p99", "pool_saturation", "acquire_timeout", "transaction_slot_wait", "stream_cancel_rate",
		"notification_queue", "provider_failure_rate", "instance_down", "identity_collision",
	} {
		for _, field := range []string{"enabled", "for_ms", "window_ms", "threshold_ratio", "threshold_ms", "threshold_count", "minimum_calls", "minimum_deliveries"} {
			hints[provisioning+"grafana.alert_rules."+rule+"."+field] = naml.ScalarHint
		}
	}
	return hints
}
