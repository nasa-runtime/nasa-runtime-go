package nadisc_kubernetes

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
	"nasa/naml"
)

const maxCredentialBytes = 1 << 20

const serviceAccountMount = "/var/run/secrets/kubernetes.io/serviceaccount"

type credentialMaterial struct {
	server      string
	ca          []byte
	certificate *tls.Certificate
	token       func(context.Context) (string, error)
}

// NewFromKubeconfig 业务作用：从宿主明确选择的 kubeconfig 和 context 准备独占查询、watch 与 TLS 信任。
// 参数说明：
// - ctx：读取并解析全部认证材料的期限。
// - path：唯一显式 kubeconfig 路径。选中条目的相对路径以此文件父目录为基准。
// - selectedContext：唯一必填 context 名称。
// - options：集群内的服务范围与预算，端点、凭据及 WatchClient 由选定配置提供。
// 返回：未发起远端访问的独占 provider。配置歧义、危险认证字段或资料失效时拒绝并隐去材料。
func NewFromKubeconfig(ctx context.Context, path, selectedContext string, options Options) (*Provider, error) {
	if ctx == nil || !opaque(path, 4096) || !opaque(selectedContext, 512) || hasCredentialOverride(options) {
		return nil, nadisc.ErrConfig
	}
	name, err := filepath.Abs(path)
	if err != nil {
		return nil, nadisc.ErrConfig
	}
	raw, err := readCredential(ctx, name)
	if err != nil {
		return nil, err
	}
	limits := naml.DefaultLimits()
	limits.TextBytes = maxCredentialBytes
	decoder, err := naml.NewYAMLDecoder(naml.DecodeOptions{
		AllowLiteralKeys: true,
		SourceBytes:      maxCredentialBytes,
		Limits:           limits,
	})
	if err != nil {
		return nil, nadisc.ErrConfig
	}
	document, err := decoder.Decode(ctx, raw)
	if err != nil {
		return nil, errors.Join(nadisc.ErrConfig, ctx.Err())
	}
	material, err := kubeCredentials(ctx, document.Tree(), filepath.Dir(name), selectedContext)
	if err != nil {
		return nil, err
	}
	return newCredentialProvider(ctx, material, options)
}

// NewInCluster 业务作用：以 Kubernetes 注入的当前 API 地址与 ServiceAccount CA 和令牌准备受限发现客户端。
// 参数说明：
// - ctx：构造和读取 CA 的实际期限。
// - mountPath：明确使用的投影卷，空值使用标准 ServiceAccount 挂载路径。
// - options：namespace、服务绑定与预算，地址及认证只取当前集群来源。
// 返回：绑定固定 HTTPS origin 的独占 provider；令牌在每次调用前读取，环境变化不会改写已构造的目标。
func NewInCluster(ctx context.Context, mountPath string, options Options) (*Provider, error) {
	if ctx == nil || hasCredentialOverride(options) {
		return nil, nadisc.ErrConfig
	}
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT_HTTPS")
	if port == "" {
		port = "443"
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || number == 0 || !opaque(host, 253) || strings.ContainsAny(host, "[]%/\\?#@") ||
		strings.ContainsFunc(host, unicode.IsSpace) {
		return nil, nadisc.ErrConfig
	}
	if strings.Contains(host, ":") {
		if _, err := netip.ParseAddr(host); err != nil {
			return nil, nadisc.ErrConfig
		}
	}
	origin, err := apiOrigin("https://" + net.JoinHostPort(host, strconv.FormatUint(number, 10)))
	if err != nil {
		return nil, err
	}
	if mountPath == "" {
		mountPath = serviceAccountMount
	}
	if !opaque(mountPath, 4096) {
		return nil, nadisc.ErrConfig
	}
	root, err := filepath.Abs(mountPath)
	if err != nil {
		return nil, nadisc.ErrConfig
	}
	// 首次装配固定唯一 CA，标准投影令牌可在同一路径原子轮换，不读取其它 kubeconfig 或系统信任。
	ca, err := readCredential(ctx, filepath.Join(root, "ca.crt"))
	if err != nil {
		return nil, err
	}
	return newCredentialProvider(ctx, credentialMaterial{
		server: origin.String(),
		ca:     ca,
		token:  credentialToken(filepath.Join(root, "token")),
	}, options)
}

// hasCredentialOverride 业务作用：保持授权工厂只有一个凭据及传输来源，避免混合不同集群身份。
// 参数说明：
// - options：调用者声明的发现范围和可选借用入口。
// 返回：存在与工厂认证来源竞争的显式配置时为 true。
func hasCredentialOverride(options Options) bool {
	return options.Endpoint != "" || options.Token != nil || options.ClientCertificate || options.WatchClient != nil
}

// Close 业务作用：停止本组件从显式认证工厂持有的短查询与长等待，等待它们实际退出再释放连接池。
// 参数说明：
// - ctx：本次等待的期限。超时后可再次等待同一次关闭。
// 返回：两类客户端关闭后成功。宿主传入的借用客户端不由此方法关闭。
func (p *Provider) Close(ctx context.Context) error {
	if p == nil || p.client == nil || ctx == nil {
		return nadisc.ErrConfig
	}
	if !p.owned {
		return nil
	}
	// 先同时关门，避免短查询等待期间长流仍可取得新的本地资格。
	p.client.StopAdmission()
	p.options.WatchClient.StopAdmission()
	return errors.Join(p.client.Close(ctx), p.options.WatchClient.Close(ctx))
}

// kubeCredentials 业务作用：沿显式 context 解析唯一 cluster 和 user，拦截会改变 TLS 或身份边界的配置。
// 参数说明：
// - ctx：读取认证文件的同一原期限。
// - tree：naml 已验证的单一未求值文档。
// - root：kubeconfig 文件的固定父目录。
// - selectedContext：宿主明确选择的 context。
// 返回：专属 CA 和恰好一种凭据。禁止执行、代理、身份替换和证书绕过。
func kubeCredentials(ctx context.Context, tree map[string]any, root, selectedContext string) (credentialMaterial, error) {
	var material credentialMaterial
	config, err := kubeEntry(tree, "contexts", "context", selectedContext)
	if err != nil {
		return material, err
	}
	clusterName, _ := config["cluster"].(string)
	userName, _ := config["user"].(string)
	cluster, err := kubeEntry(tree, "clusters", "cluster", clusterName)
	if err != nil {
		return material, err
	}
	user, err := kubeEntry(tree, "users", "user", userName)
	if err != nil {
		return material, err
	}
	if value, exists := cluster["insecure-skip-tls-verify"]; exists && value != false {
		return material, nadisc.ErrConfig
	}
	if hasKubeField(cluster, "proxy-url", "tls-server-name") ||
		hasKubeField(user, "exec", "auth-provider", "as", "as-uid", "as-groups", "as-user-extra", "username", "password") {
		// 所选条目的外部命令、代理及身份替换会越出被冻结的认证边界，解析时即拒绝。
		return material, nadisc.ErrConfig
	}
	server, _ := cluster["server"].(string)
	target, err := apiOrigin(server)
	if err != nil {
		return material, err
	}
	material.server = target.String()
	material.ca, err = kubeCertificate(ctx, cluster, root, "certificate-authority")
	if err != nil {
		return material, err
	}
	inline := hasKubeField(user, "token")
	rotating := hasKubeField(user, "tokenFile")
	cert := hasKubeField(user, "client-certificate", "client-certificate-data", "client-key", "client-key-data")
	switch {
	case inline && !rotating && !cert:
		token, _ := user["token"].(string)
		if !validBearer(token) {
			return material, nadisc.ErrConfig
		}
		material.token = func(context.Context) (string, error) {
			return token, nil
		}
	case rotating && !inline && !cert:
		path, _ := user["tokenFile"].(string)
		if !opaque(path, 4096) {
			return material, nadisc.ErrConfig
		}
		material.token = credentialToken(credentialPath(root, path))
	case cert && !inline && !rotating:
		certificate, err := kubeCertificate(ctx, user, root, "client-certificate")
		if err != nil {
			return material, err
		}
		key, err := kubeCertificate(ctx, user, root, "client-key")
		if err != nil {
			return material, err
		}
		identity, err := tls.X509KeyPair(certificate, key)
		if err != nil {
			return material, nadisc.ErrConfig
		}
		material.certificate = &identity
	default:
		// 两种来源并存时不存在可确定的认证身份，不能依赖隐式优先级。
		return material, nadisc.ErrConfig
	}
	return material, nil
}

// newCredentialProvider 业务作用：用同一专属 TLS 证据配置独立短查询与 watch 池并交付唯一关闭责任。
// 参数说明：
// - ctx：工厂原准备期限。
// - material：经过显式来源解析的固定 origin、证书与认证。
// - options：宿主声明的业务范围和请求预算。
// 返回：同时准备成功后交付；失败会关闭已经建成的私有客户端。
func newCredentialProvider(ctx context.Context, material credentialMaterial, options Options) (*Provider, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(material.ca) {
		return nil, nadisc.ErrConfig
	}
	if options.Timeout == 0 {
		options.Timeout = 3 * time.Second
	}
	if options.WatchTimeout == 0 {
		options.WatchTimeout = 30 * time.Second
	}
	if options.MaxResponseBytes == 0 {
		options.MaxResponseBytes = 4 << 20
	}
	transport := httpclient.DefaultTransportConfig()
	config := httpclient.DefaultConfig()
	config.Timeout = options.Timeout
	config.MaxResponseBytes = options.MaxResponseBytes
	reader, err := httpclient.NewOwnedTLSClient(config, transport, roots, material.certificate)
	if err != nil {
		return nil, nadisc.ErrConfig
	}
	config.Timeout = options.Timeout + options.WatchTimeout
	watcher, err := httpclient.NewOwnedTLSClient(config, transport, roots, material.certificate)
	if err != nil {
		_ = reader.Close(ctx)
		return nil, nadisc.ErrConfig
	}
	options.Endpoint = material.server
	options.Token = material.token
	options.ClientCertificate = material.certificate != nil
	options.WatchClient = watcher
	provider, err := New(reader, options)
	if err != nil || ctx.Err() != nil {
		_ = reader.Close(ctx)
		_ = watcher.Close(ctx)
		return nil, errors.Join(err, ctx.Err())
	}
	provider.owned = true
	return provider, nil
}

// kubeEntry 业务作用：从显式关系中取得唯一命名对象，防止 kubeconfig 重名导致选择含混。
// 参数说明：
// - tree：未求值的完整配置树。
// - group：内建列表字段。
// - inner：对应类型的嵌套对象字段。
// - name：原 context 或关联名称。
// 返回：唯一匹配的合法映射；缺席、重名和非法类型拒绝。
func kubeEntry(tree map[string]any, group, inner, name string) (map[string]any, error) {
	if !opaque(name, 512) {
		return nil, nadisc.ErrConfig
	}
	items, _ := tree[group].([]any)
	var result map[string]any
	for _, item := range items {
		entry, _ := item.(map[string]any)
		if entry["name"] != name {
			continue
		}
		object, valid := entry[inner].(map[string]any)
		if result != nil || !valid {
			return nil, nadisc.ErrConfig
		}
		result = object
	}
	if result == nil {
		return nil, nadisc.ErrConfig
	}
	return result, nil
}

// hasKubeField 业务作用：以配置键是否存在判定认证来源或危险覆盖，空值同样属于显式声明。
// 参数说明：
// - entry：所选对象的配置。
// - fields：本组件固定要查验的键。
// 返回：任一指定键已声明时为 true。
func hasKubeField(entry map[string]any, fields ...string) bool {
	for _, field := range fields {
		if _, exists := entry[field]; exists {
			return true
		}
	}
	return false
}

// kubeCertificate 业务作用：读取唯一显式证书或密钥来源，防止文件与内联数据互相覆盖。
// 参数说明：
// - ctx：原认证加载期限。
// - entry：已选中的 cluster 或 user。
// - root：kubeconfig 的固定父目录。
// - key：本组件支持的证书路径字段。
// 返回：有界文件或严格 Base64 解码结果。来源歧义或内容非法时拒绝。
func kubeCertificate(ctx context.Context, entry map[string]any, root, key string) ([]byte, error) {
	path, pathSet := entry[key]
	inlined, inlineSet := entry[key+"-data"]
	if pathSet == inlineSet {
		return nil, nadisc.ErrConfig
	}
	if pathSet {
		name, _ := path.(string)
		if !opaque(name, 4096) {
			return nil, nadisc.ErrConfig
		}
		return readCredential(ctx, credentialPath(root, name))
	}
	encoded, _ := inlined.(string)
	if len(encoded) == 0 || len(encoded) > maxCredentialBytes {
		return nil, nadisc.ErrConfig
	}
	bytes, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return nil, nadisc.ErrConfig
	}
	return bytes, nil
}

// credentialPath 业务作用：把选定 kubeconfig 的相对引用永久绑定到文件所在位置。
// 参数说明：
// - root：原 kubeconfig 父目录。
// - path：宿主配置中的证书、密钥或令牌文件。
// 返回：固定绝对路径，与运行期间改变进程目录无关。
func credentialPath(root, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(root, path)
}

// credentialToken 业务作用：每次发送前读取固定普通文件，支持集群令牌轮换。
// 参数说明：
// - path：已冻结的令牌位置，允许卷更新标准 Kubernetes 符号链接。
// 返回：当前凭据供应函数，文件缺失、超限或令牌无效会撤销旧授权。
func credentialToken(path string) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		data, err := readCredential(ctx, path)
		if err != nil {
			return "", errors.Join(nadisc.ErrAuthority, ctx.Err())
		}
		token := strings.TrimSpace(string(data))
		if !validBearer(token) {
			return "", nadisc.ErrAuthority
		}
		return token, nil
	}
}

// validBearer 业务作用：限制发送到原 TLS 集群的 Bearer 凭据，避免非法请求头。
// 参数说明：
// - token：尚未写入请求头的原凭据。
// 返回：非空、长度受限且无空白或控制字符时为 true。
func validBearer(token string) bool {
	return opaque(token, 8192) && !strings.ContainsFunc(token, unicode.IsSpace)
}

// readCredential 业务作用：从明确文件取得有界认证字节，防止 FIFO、设备、轮换及增长绕过限额。
// 参数说明：
// - ctx：加载或单次请求的原期限。
// - path：经过显式授权的认证文件位置。
// 返回：不超过一 MiB 的普通文件内容。拒绝后不返回原路径、正文或外部错误。
func readCredential(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := openCredentialFile(path)
	if err != nil {
		return nil, nadisc.ErrConfig
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxCredentialBytes {
		return nil, nadisc.ErrConfig
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxCredentialBytes+1))
	if err != nil || len(raw) > maxCredentialBytes {
		return nil, nadisc.ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return raw, nil
}
