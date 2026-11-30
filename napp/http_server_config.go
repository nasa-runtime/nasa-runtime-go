package napp

import (
	"context"
	"errors"
	"time"

	"nasa/internal/nawebscope"
	"nasa/nabudget"
	"nasa/naml"
)

const serverConfigPath = "server"

var ErrHTTPServerPlan = errors.New("napp: invalid server listener configuration")

var httpServerFields = []string{
	"enabled", "host", "port", "context_path", "context-path",
	"graceful_shutdown_timeout_ms", "http2",
}

// HTTPServerPlan 冻结同一配置快照中用于应用监听的地址、路径和运输声明。
type HTTPServerPlan struct {
	declaration map[string]any
	options     *HTTPServerOptions
}

type httpServerFileConfig struct {
	Enabled          *bool            `naml:"enabled"`
	Host             *string          `naml:"host"`
	Port             *uint16          `naml:"port"`
	ContextPath      *string          `naml:"context_path"`
	ContextPathAlias *string          `naml:"context-path"`
	GracefulTimeout  *uint64          `naml:"graceful_shutdown_timeout_ms"`
	HTTP2            *http2FileConfig `naml:"http2"`
}

type http2FileConfig struct {
	Enabled                      bool    `naml:"enabled,optional"`
	EnableConnectProtocol        bool    `naml:"enable_connect_protocol,optional"`
	MaxConnections               uint64  `naml:"max_connections,optional"`
	HandshakeMillis              uint64  `naml:"connection_handshake_timeout_ms,optional"`
	MaxConcurrentStreams         uint32  `naml:"max_concurrent_streams,optional"`
	InitialStreamWindowSize      uint32  `naml:"initial_stream_window_size,optional"`
	InitialConnectionWindowSize  uint32  `naml:"initial_connection_window_size,optional"`
	MaxFrameSize                 uint32  `naml:"max_frame_size,optional"`
	MaxHeaderListSize            uint32  `naml:"max_header_list_size,optional"`
	HeaderTableSize              uint32  `naml:"header_table_size,optional"`
	MaxSendBufferSize            uint32  `naml:"max_send_buffer_size,optional"`
	MaxPendingAcceptResetStreams uint32  `naml:"max_pending_accept_reset_streams,optional"`
	MaxLocalErrorResetStreams    uint32  `naml:"max_local_error_reset_streams,optional"`
	KeepAliveIntervalMillis      uint64  `naml:"keep_alive_interval_ms,optional"`
	KeepAliveTimeoutMillis       uint64  `naml:"keep_alive_timeout_ms,optional"`
	MaxConnectionAgeMillis       *uint64 `naml:"max_connection_age_ms,optional"`
}

// HTTPServerPlan 从 server 原字段构造应用监听的固定计划。
//
// 业务作用：在真正绑定前核对地址、路径、协议和容量，保持省略和显式禁用的业务区别。
// 参数说明:
//   - ctx：读取原配置和验证全部监听字段的共同期限。
//
// 返回：可登记启动保护和创建监听组件的不可变计划；段类型或运输声明非法时拒绝。
func (s *ConfigSnapshot) HTTPServerPlan(ctx context.Context) (*HTTPServerPlan, error) {
	if ctx == nil {
		return nil, ErrHTTPServerPlan
	}
	node, exists, err := s.Lookup(ctx, serverConfigPath)
	if err != nil {
		return nil, err
	}
	fields, mapping := node.(map[string]any)
	if exists && !mapping {
		return nil, ErrHTTPServerPlan
	}
	declaration := selectStartupConfigFields(fields, httpServerFields)
	if !strictHTTPServerFields(declaration) {
		return nil, ErrHTTPServerPlan
	}
	binder, err := naml.NewBinder(naml.BindOptions{})
	if err != nil {
		return nil, err
	}
	var source httpServerFileConfig
	if _, err := binder.Bind(ctx, declaration, &source); err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return nil, canceled
		}
		return nil, ErrHTTPServerPlan
	}
	options, err := source.options()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &HTTPServerPlan{declaration: declaration, options: options}, nil
}

// strictHTTPServerFields 核对原文件值的类型，保留缺席和显式值的区别。
//
// 业务作用：端口、协议开关和停止预算必须以各自的配置类型出现，避免字符串转换改变接流边界。
// 参数说明:
//   - fields：当前已选监听字段及其原 HTTP/2 对象。
//
// 返回：原值类型和运输数值处于有界范围时为 true，绑定器继续验证目的类型。
func strictHTTPServerFields(fields map[string]any) bool {
	for name, value := range fields {
		var valid bool
		switch name {
		case "enabled":
			_, valid = value.(bool)
		case "host", "context_path", "context-path":
			_, valid = value.(string)
		case "port":
			_, valid = configUnsigned(value)
		case "graceful_shutdown_timeout_ms":
			number, numeric := configUnsigned(value)
			valid = value == nil || numeric && number > 0 && number <= maxHTTPServerMillis
		case "http2":
			if object, ok := value.(map[string]any); ok {
				valid = strictHTTP2FileFields(object)
			}
		}
		if !valid {
			return false
		}
	}
	return true
}

const maxHTTPServerMillis = uint64(nabudget.MaxRequestDuration / time.Millisecond)

// strictHTTP2FileFields 在运行前验证同端口运输可使用的精确配置。
//
// 业务作用：即使 h2c 暂停，连接容量仍影响 HTTP/1；所有声明都必须合法，以免以后启用时获得不同的默认运输。
// 参数说明:
//   - fields：server.http2 原对象。
//
// 返回：每个已支持字段的类型及范围合法时为 true；未知或未受管的运输边界拒绝。
func strictHTTP2FileFields(fields map[string]any) bool {
	connect, _ := fields["enable_connect_protocol"].(bool)
	enabled, _ := fields["enabled"].(bool)
	if connect && !enabled {
		// 显式协议能力必须有实际 h2c 监听承接，关闭时不能制造配置已生效的假象。
		return false
	}
	for name, value := range fields {
		if name == "enabled" || name == "enable_connect_protocol" {
			if _, valid := value.(bool); !valid {
				return false
			}
			continue
		}
		minimum, maximum := uint64(1), uint64(0)
		switch name {
		case "max_connections":
			maximum = maxHTTPServerConnections
		case "connection_handshake_timeout_ms":
			maximum = uint64(maxHTTPServerHandshakeTimeout / time.Millisecond)
		case "max_concurrent_streams":
			maximum = 65535
		case "initial_stream_window_size":
			maximum = 1 << 20
		case "initial_connection_window_size":
			maximum = 16 << 20
		case "max_frame_size":
			minimum, maximum = 16<<10, 65535
		case "max_header_list_size":
			maximum = 64 << 10
		case "header_table_size":
			maximum = 16 << 10
		case "max_send_buffer_size":
			maximum = maxHTTP2SendBufferSize
		case "max_pending_accept_reset_streams", "max_local_error_reset_streams":
			maximum = maxHTTP2ResetStreams
		case "keep_alive_interval_ms", "keep_alive_timeout_ms":
			maximum = maxHTTPServerMillis
		case "max_connection_age_ms":
			if value == nil {
				continue
			}
			minimum = uint64(minHTTPConnectionAge / time.Millisecond)
			maximum = uint64(maxHTTPConnectionAge / time.Millisecond)
		}
		number, valid := configUnsigned(value)
		if !valid || number < minimum || number > maximum {
			return false
		}
	}
	return true
}

// options 生成一份可交给原监听组件的文件配置。
//
// 业务作用：区分文件缺省端口和显式零端口，并在关闭开关生效前校验原地址与协议。
// 参数说明: 无。
// 返回：启用时为已确认的监听选项，关闭时为 nil；别名冲突和实际引擎无法交付的限额拒绝。
func (source httpServerFileConfig) options() (*HTTPServerOptions, error) {
	mount, validMount := resolveFileHTTPMount(source.ContextPath, source.ContextPathAlias)
	if !validMount {
		return nil, ErrHTTPServerPlan
	}
	options := &HTTPServerOptions{
		Host:                 httpGovernanceValue(source.Host, defaultHTTPServerHost),
		Port:                 httpGovernanceValue(source.Port, uint16(8080)),
		ContextPath:          mount,
		MaxConnections:       defaultHTTPServerConnections,
		HandshakeTimeout:     defaultHTTPServerHandshakeTimeout,
		requirePolicyContext: mount != "",
	}
	if !validHTTPServerHost(options.Host) {
		return nil, ErrHTTPServerPlan
	}
	if source.GracefulTimeout != nil {
		options.GracefulShutdownTimeout = time.Duration(*source.GracefulTimeout) * time.Millisecond
	}
	if transport := source.HTTP2; transport != nil {
		if transport.MaxConnections != 0 {
			options.MaxConnections = int(transport.MaxConnections)
		}
		if transport.HandshakeMillis != 0 {
			options.HandshakeTimeout = time.Duration(transport.HandshakeMillis) * time.Millisecond
		}
		if transport.MaxConnectionAgeMillis != nil {
			options.MaxConnectionAge = time.Duration(*transport.MaxConnectionAgeMillis) * time.Millisecond
		}
		if transport.Enabled {
			h2 := &HTTP2TransportOptions{
				MaxConcurrentStreams:         transport.MaxConcurrentStreams,
				InitialStreamWindowSize:      transport.InitialStreamWindowSize,
				InitialConnectionWindowSize:  transport.InitialConnectionWindowSize,
				MaxFrameSize:                 transport.MaxFrameSize,
				MaxHeaderListSize:            transport.MaxHeaderListSize,
				HeaderTableSize:              transport.HeaderTableSize,
				MaxSendBufferSize:            transport.MaxSendBufferSize,
				MaxPendingAcceptResetStreams: transport.MaxPendingAcceptResetStreams,
				MaxLocalErrorResetStreams:    transport.MaxLocalErrorResetStreams,
				KeepAliveInterval:            time.Duration(transport.KeepAliveIntervalMillis) * time.Millisecond,
				KeepAliveTimeout:             time.Duration(transport.KeepAliveTimeoutMillis) * time.Millisecond,
				EnableConnectProtocol:        transport.EnableConnectProtocol,
			}
			if _, err := freezeHTTP2Transport(*h2); err != nil {
				return nil, ErrHTTPServerPlan
			}
			options.HTTP2 = h2
		}
	}
	if source.Enabled != nil && !*source.Enabled {
		// 先校验再确认停用，确保同代文件不会在以后启用时扩大运输边界。
		return nil, nil
	}
	return options, nil
}

// resolveFileHTTPMount 收敛监听和授权配置共用的文件路径。
//
// 业务作用：别名与标准键只能选一个；同一固定前缀决定可接流的线上模板及其授权身份。
// 参数说明:
//   - path：标准文件键的原值。
//   - alias：别名文件键的原值。
//
// 返回：无二义且合法的原路径及 true；冲突或非法路径返回 false。
func resolveFileHTTPMount(path, alias *string) (string, bool) {
	if path != nil && alias != nil {
		return "", false
	}
	mount := httpGovernanceValue(path, httpGovernanceValue(alias, ""))
	return mount, nawebscope.ValidMountPath(mount)
}

// Options 返回原启动快照的独立监听选项。
//
// 业务作用：宿主可以明确注入授权 owner 和组件名称，原计划仍可用于复验运行代次。
// 参数说明: 无。
// 返回：监听选项的独立副本；server 明确停用时返回 nil，未初始化计划返回 ErrHTTPServerPlan。
func (p *HTTPServerPlan) Options() (*HTTPServerOptions, error) {
	if p == nil || p.declaration == nil {
		return nil, ErrHTTPServerPlan
	}
	if p.options == nil {
		return nil, nil
	}
	options := *p.options
	if options.HTTP2 != nil {
		h2 := *options.HTTP2
		options.HTTP2 = &h2
	}
	return &options, nil
}
