// Package namappersqlite 提供固定SQLite来源、静态方法的强类型查询、参数化集合缓存、显式写返回、同步结果消费及mandatory写命令。
// 实际SQL、结果映射、缓存与codec和影响量门禁在原受管执行域内完成，不创建隐式事务或交付原生控制权。
// 固定方法的逻辑、原生窗口及独立stream统计与历史读者不授予业务执行权。
package namappersqlite

import (
	"context"
	"errors"
	"log/slog"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrInvalid = errors.New("namapper-sqlite: invalid declaration")
var ErrMethodMismatch = errors.New("namapper-sqlite: method does not match bound query")
var ErrQueryFailed = errors.New("namapper-sqlite: query failed")
var ErrArgumentCount = errors.New("namapper-sqlite: argument count mismatch")
var ErrNotFound = core.ErrMapperNotFound

type ClientConfig struct {
	Source               *sqlite.DataSource
	Catalog              *core.MapperMethodCatalog
	NativeSlowThresholds *core.MapperSlowThresholds
	NativeSlowLog        *NativeSlowLogConfig
	AlertPolicy          *core.MapperAlertPolicy
}

type Client struct {
	state *clientState
}

type clientState struct {
	source      sqlite.DataSource
	identity    sqlite.DataSourceIdentity
	catalog     core.MapperMethodCatalog
	calls       *callState
	native      *nativeState
	nativeLogs  *nativeSlowLogState
	alerts      *core.MapperAlertPolicy
	cacheEvents core.MapperCacheObserver
	streams     *streamState
}

// NewClient 业务作用：冻结真实SQLite来源与静态方法目录，旧client不按名称回退到同名新owner或其它driver。
// 参数说明：
// - ctx：独立启动context，不能处于任何受管SQL域。
// - config：已准备来源、同一SQLite目录、可选原目录Native慢阈值、限频日志及通知政策；阈值也作为stream独立Active基线，缺省1000毫秒、30秒日志间隔且不通知。
// 返回：完整绑定client；来源、目录或资格不符拒绝，不创建连接、安装全局目录或接管owner。
func NewClient(ctx context.Context, config ClientConfig) (*Client, error) {
	if ctx == nil || config.Source == nil || config.Catalog == nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	source, catalog := *config.Source, *config.Catalog
	var alerts *core.MapperAlertPolicy
	if config.AlertPolicy != nil {
		frozen := *config.AlertPolicy
		alerts = &frozen
	}
	slowLogConfig := DefaultNativeSlowLogConfig()
	if config.NativeSlowLog != nil {
		slowLogConfig = *config.NativeSlowLog
	}
	identity, err := source.Identity()
	if err != nil || identity.OwnerID == 0 {
		observePreparation(false)
		return nil, ErrInvalid
	}
	methods, err := catalog.Methods()
	if err != nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	for _, method := range methods {
		description, err := method.Description()
		if err != nil || description.Driver != "sqlite" || description.Datasource != identity.Name {
			observePreparation(false)
			return nil, ErrMethodMismatch
		}
	}
	observer, err := core.NewMapperCallObserver(&catalog)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	cacheEvents, err := core.NewMapperCacheObserver(&catalog)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	thresholds := make([]uint64, len(methods))
	var thresholdPolicy *core.MapperSlowThresholds
	if config.NativeSlowThresholds == nil {
		for index := range thresholds {
			thresholds[index] = core.DefaultMapperSlowMilliseconds
		}
	} else {
		// 策略先按原目录完整冻结，空目录也不能绕过身份校验；宿主context不能重绑之后的原生判定。
		policy := *config.NativeSlowThresholds
		thresholdPolicy = &policy
		thresholds, err = policy.Values(&catalog)
		if err != nil {
			observePreparation(false)
			return nil, err
		}
	}
	// 通知输出权限与实际原生慢定义必须在宿主context前绑定，同名目录或不同阈值不能借用原队列。
	if alerts != nil && alerts.ValidateThresholds(&catalog, thresholdPolicy) != nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	native, err := newNativeState(methods, thresholds)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	streams, err := core.NewMapperStreamObserverWithSlowThresholds(&catalog, thresholdPolicy)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	nativeLogs, err := newNativeSlowLogState(methods, thresholds, slowLogConfig)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	if _, err := source.CheckTransactionScope(ctx, sqlite.TransactionForbidden); err != nil {
		observePreparation(false)
		return nil, err
	}
	client := &Client{state: &clientState{
		source:      source,
		identity:    identity,
		catalog:     catalog,
		native:      native,
		nativeLogs:  nativeLogs,
		alerts:      alerts,
		cacheEvents: *cacheEvents,
		streams: &streamState{
			observer: streams,
			reader:   *streams,
		},
		calls: &callState{
			observer: observer,
			reader:   *observer,
		},
	}}
	observePreparation(true)
	mapperLogger.Info("SQLite Mapper source bound", "operation", "client_bound", "source_id", identity.OwnerID, "methods", len(methods), "alerts_configured", alerts != nil)
	return client, nil
}

// Identity 业务作用：读取client固定的原来源历史身份，不能据此恢复关闭后的SQL权限。
// 参数说明: 无。
// 返回：原身份副本；无效client拒绝，不查询文件或按名称重绑。
func (c *Client) Identity() (sqlite.DataSourceIdentity, error) {
	if c == nil || c.state == nil {
		return sqlite.DataSourceIdentity{}, ErrInvalid
	}
	return c.state.identity, nil
}

// String 业务作用：默认client展示不展开来源或静态SQL目录。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Client) String() string {
	return "namappersqlite.Client"
}

// GoString 业务作用：详细格式化保持client业务材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Client) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构化日志不自动展开client声明或原来源。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Client) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
