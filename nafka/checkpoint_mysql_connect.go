package nafka

import (
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// OpenMySQLCheckpointStore 业务作用：冻结单一 MySQL TCP 端点及传输身份，并独立管理其连接。
// 参数说明：
// - endpoint：mysql:// 地址，可声明 URL 凭据及 ssl-mode、ssl-ca、ssl-cert、ssl-key。
// - namespace：当前数据库内的稳定任务隔离名。
// - timeout：单次操作的原生期限，范围 100 毫秒到 60 秒。
// - capacity：同时可承接的物理会话数，范围 1 到 1024。
// 返回：首次操作时才建连的共享存储。非法端点、TLS 降级与无效证书配置均拒绝。
func OpenMySQLCheckpointStore(endpoint, namespace string, timeout time.Duration, capacity int) (*MySQLCheckpointStore, error) {
	if !validReplayTask(namespace) || timeout < 100*time.Millisecond || timeout > time.Minute || capacity < 1 || capacity > 1024 {
		return nil, ErrCheckpointConfig
	}
	config, err := mysqlCheckpointConnection(endpoint, timeout)
	if err != nil {
		return nil, err
	}
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, ErrCheckpointConfig
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(capacity)
	// 每次操作获得实际节点的新会话，空闲池连接不消耗独占会话额度。
	db.SetMaxIdleConns(0)
	return &MySQLCheckpointStore{
		db:        db,
		database:  config.DBName,
		namespace: namespace,
		timeout:   timeout,
		slots:     make(chan struct{}, capacity),
		ownsDB:    true,
	}, nil
}

// Close 业务作用：封闭存储自行管理的连接入口，归还其连接池资源。
// 参数说明: 无。
// 返回：重复关闭成功。已有 lease 仍须在业务回调真正退出后显式归还，应用提供的连接池由应用管理。
func (s *MySQLCheckpointStore) Close() error {
	if s == nil || !s.ownsDB || s.closed.Swap(true) {
		return nil
	}
	// 封闭后续借用。原 lease 的物理连接直到该 lease 关闭才归还，以免在途回调提前失去独占。
	if err := s.db.Close(); err != nil {
		return ErrCheckpointIO
	}
	return nil
}

// mysqlCheckpointConnection 业务作用：由严格单端点 URL 构造隔离的原生 MySQL 连接选项。
// 参数说明：
// - endpoint：带选定数据库和可选传输材料的地址。
// - timeout：拨号和底层读写的最长时间。
// 返回：只包含受支持连接选项的配置；解析失败仅公开通用配置错误。
func mysqlCheckpointConnection(endpoint string, timeout time.Duration) (*mysql.Config, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "mysql" || parsed.Opaque != "" || strings.Contains(endpoint, "#") ||
		parsed.RawPath != "" || !validCheckpointDatabase(strings.TrimPrefix(parsed.Path, "/")) {
		return nil, ErrCheckpointConfig
	}
	host := parsed.Hostname()
	port := parsed.Port()
	canonical := host
	if port != "" || strings.Contains(host, ":") {
		canonical = strings.TrimSuffix(net.JoinHostPort(host, port), ":")
	}
	if !mysqlCheckpointHost(host) || parsed.Host != canonical {
		return nil, ErrCheckpointConfig
	}
	if port == "" {
		port = "3306"
	}
	if number, err := strconv.ParseUint(port, 10, 16); err != nil || number == 0 {
		return nil, ErrCheckpointConfig
	}
	settings, err := url.ParseQuery(parsed.RawQuery)
	if err != nil {
		return nil, ErrCheckpointConfig
	}
	transport, err := mysqlCheckpointTLS(host, settings)
	if err != nil {
		return nil, err
	}
	config := mysql.NewConfig()
	config.Net = "tcp"
	config.Addr = net.JoinHostPort(host, port)
	config.DBName = strings.TrimPrefix(parsed.Path, "/")
	config.TLS = transport
	config.Timeout = timeout
	config.ReadTimeout = timeout
	config.WriteTimeout = timeout
	config.Logger = mysqlCheckpointDriverLogger{}
	if parsed.User != nil {
		config.User = parsed.User.Username()
		config.Passwd, _ = parsed.User.Password()
		if strings.ContainsAny(config.User, "\x00\r\n") || strings.ContainsAny(config.Passwd, "\x00\r\n") {
			return nil, ErrCheckpointConfig
		}
	}
	return config, nil
}

// mysqlCheckpointHost 业务作用：确保目标能明确解析为单个 IP 或 DNS 主机，且可作为 TLS 身份。
// 参数说明：
// - host：URL 中去除端口和 IPv6 方括号后的主机。
// 返回：独立合法主机为 true，拒绝代理列表、作用域和无法校验的名称。
func mysqlCheckpointHost(host string) bool {
	if address, err := netip.ParseAddr(host); err == nil {
		return address.Zone() == ""
	}
	host = strings.TrimSuffix(host, ".")
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range label {
			if (c < '0' || c > '9') && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') && c != '-' {
				return false
			}
		}
	}
	return true
}

// mysqlCheckpointTLS 业务作用：冻结经主机名验证的加密传输和可选客户端身份。
// 参数说明：
// - host：连接必须匹配的 MySQL 服务端身份。
// - settings：URL 中显式声明的 TLS 模式和证书文件。
// 返回：默认严格的 TLS 配置，仅显式 DISABLED 可返回空配置；降级、重复及无效材料拒绝。
func mysqlCheckpointTLS(host string, settings url.Values) (*tls.Config, error) {
	for key, values := range settings {
		switch key {
		case "ssl-mode", "ssl-ca", "ssl-cert", "ssl-key":
			if len(values) != 1 || values[0] == "" {
				return nil, ErrCheckpointConfig
			}
		default:
			return nil, ErrCheckpointConfig
		}
	}
	mode, ca, cert, key := settings.Get("ssl-mode"), settings.Get("ssl-ca"), settings.Get("ssl-cert"), settings.Get("ssl-key")
	switch mode {
	case "DISABLED":
		// 明文配置同时携带证书属于互相矛盾的声明，不能悄悄丢弃服务端或客户端身份。
		if ca != "" || cert != "" || key != "" {
			return nil, ErrCheckpointConfig
		}
		return nil, nil
	case "", "VERIFY_IDENTITY":
	default:
		return nil, ErrCheckpointConfig
	}
	if (cert == "") != (key == "") {
		return nil, ErrCheckpointConfig
	}
	transport := &tls.Config{
		ServerName: host,
		MinVersion: tls.VersionTLS12,
	}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, ErrCheckpointConfig
		}
		// 显式 CA 界定这个端点的信任域，不继承与该部署无关的系统根证书。
		transport.RootCAs = x509.NewCertPool()
		if !transport.RootCAs.AppendCertsFromPEM(pem) {
			return nil, ErrCheckpointConfig
		}
	}
	if cert != "" {
		identity, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, ErrCheckpointConfig
		}
		transport.Certificates = []tls.Certificate{identity}
	}
	return transport, nil
}

type mysqlCheckpointDriverLogger struct{}

// Print 业务作用：将底层诊断限制在公开 checkpoint 错误分类，避免驱动将远端原文写入进程日志。
// 参数说明：
// - messages：底层驱动交付的诊断值，可能含有传输或认证细节。
// 返回：无返回值。诊断值不从此入口发布。
func (mysqlCheckpointDriverLogger) Print(messages ...any) {
}
