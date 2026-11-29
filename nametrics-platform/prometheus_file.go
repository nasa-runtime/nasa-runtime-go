package nametrics_platform

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"nasa/nabase/httpclient"
)

var (
	// ErrResourceOwner 表示已有平台资源缺少本部署授权的确切归属。
	ErrResourceOwner = errors.New("nametrics-platform: platform resource belongs to another owner")
	// ErrPrometheusReload 表示配置已提交后仍未获得 Prometheus reload 确认。
	ErrPrometheusReload = errors.New("nametrics-platform: Prometheus reload is unconfirmed")
)

// PrometheusPublisherOptions 绑定同一部署文件权威、显式发布位置和固定 reload 端点。
type PrometheusPublisherOptions struct {
	Discovery  *DiscoveryPlan
	Authority  Authority
	Client     *httpclient.Client
	ConfigFile string
	ReloadURL  string
}

// PrometheusPublisher 持有独立冻结的采集配置和远端 reload 请求。
type PrometheusPublisher struct {
	authority Authority
	discovery *discoveryState
	client    *httpclient.Client
	reload    *httpclient.Request
	filename  string
	marker    []byte
	document  []byte
}

// PrometheusPublication 区分本地已发布与 Prometheus 真实接收 reload 两项提交事实。
type PrometheusPublication struct {
	Published  bool
	Reloaded   bool
	StatusCode int
}

// NewPrometheusPublisher 业务作用：冻结本部署逐容器配置与 reload 端点，使副作用只发生在原文件权威和授权范围内。
// 参数说明：
// - options：原 Docker DNS 计划、原文件锁、固定文件和有界 HTTP 客户端。
// 返回：准备好的发布者。发现模式、文件位置、权威部署或远端地址不匹配时拒绝，不写文件或联网。
func NewPrometheusPublisher(options PrometheusPublisherOptions) (*PrometheusPublisher, error) {
	if options.Discovery == nil || options.Discovery.state == nil || options.Discovery.state.options.Mode != DiscoveryDockerDNS ||
		options.Authority == nil || options.Authority.scope() == nil || options.Client == nil || !validPlatformFile(options.ConfigFile) ||
		*options.Discovery.state.scope != *options.Authority.scope() {
		return nil, ErrInvalid
	}
	authority := options.Authority.freeze()
	if file, ok := authority.(*FileAuthority); ok {
		if filepath.Clean(options.ConfigFile) == filepath.Clean(file.state.path) {
			return nil, ErrInvalid
		}
	}
	parsed, err := url.Parse(options.ReloadURL)
	if err != nil || parsed.User != nil || strings.Contains(options.ReloadURL, "#") || parsed.Hostname() == "" ||
		parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, ErrInvalid
	}
	reload, err := options.Client.NewRequest(httpclient.RequestConfig{
		URL:      options.ReloadURL,
		Method:   http.MethodPost,
		External: true,
	})
	if err != nil {
		return nil, ErrInvalid
	}
	payload, err := options.Discovery.PrometheusConfig()
	if err != nil {
		return nil, err
	}
	marker := []byte("# nasa-owner:" + options.Discovery.state.scope.ownerID("owner") + "\n")
	return &PrometheusPublisher{
		authority: authority,
		discovery: options.Discovery.state,
		client:    options.Client,
		reload:    reload,
		filename:  options.ConfigFile,
		marker:    marker,
		document:  bytes.Join([][]byte{marker, payload, {'\n'}}, nil),
	}, nil
}

// Publish 业务作用：先原子放置属于本部署的完整配置，再复验原权威并通知固定 Prometheus 接收端。
// 参数说明：
// - ctx：覆盖文件准备、原子提交和 reload 的总操作预算。
// 返回：已发布及已确认事实和固定错误。reload 失败保留完整文件与已发布凭证供同 owner 再次协调。
func (p *PrometheusPublisher) Publish(ctx context.Context) (PrometheusPublication, error) {
	if p == nil || p.client == nil || ctx == nil {
		return PrometheusPublication{}, ErrInvalid
	}
	var result PrometheusPublication
	if err := p.authority.guard(ctx, func(ctx context.Context) error {
		var err error
		result.Published, err = p.publishFile(ctx)
		return err
	}); err != nil {
		return result, err
	}
	// 文件发布与远端 reload 是两次独立副作用，失去共享权威后停止后续通知。
	err := p.authority.guard(ctx, func(ctx context.Context) error {
		response, requestErr := p.client.DoHeaders(ctx, p.reload)
		if response != nil {
			result.StatusCode = response.StatusCode
			result.Reloaded = response.StatusCode >= 200 && response.StatusCode < 300
		}
		if result.Reloaded {
			return nil
		}
		if requestErr != nil && ctx.Err() != nil {
			return errors.Join(ErrPrometheusReload, ctx.Err())
		}
		return ErrPrometheusReload
	})
	return result, err
}

// publishFile 业务作用：通过同目录私有暂存区完整替换本部署文件，保持活动读取者只见上一版或完整新配置。
// 参数说明：
// - ctx：取消前必须核对本次原子写入资格。
// 返回：文件实际已切换的事实。陌生标记、路径替换或者写入失败时保留原资源。
func (p *PrometheusPublisher) publishFile(ctx context.Context) (bool, error) {
	previous, err := p.ownedFile()
	if err != nil {
		return false, err
	}
	directory := filepath.Dir(p.filename)
	temporary, err := os.CreateTemp(directory, ".nasa-prometheus-pending-")
	if err != nil {
		return false, ErrPlatformFile
	}
	name := temporary.Name()
	defer func() {
		_ = temporary.Close()
		_ = os.Remove(name)
	}()
	permissions := os.FileMode(0644)
	if previous != nil {
		permissions = previous.Mode().Perm()
	}
	if err := temporary.Chmod(permissions); err != nil {
		return false, ErrPlatformFile
	}
	count, err := temporary.Write(p.document)
	if err != nil || count != len(p.document) || temporary.Sync() != nil || temporary.Close() != nil {
		return false, ErrPlatformFile
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	current, err := p.ownedFile()
	if err != nil {
		return false, err
	}
	if previous == nil {
		// 首次发布使用不可覆盖的原子链接提交，避免错过并发出现的其它资源。
		if current != nil {
			return false, ErrResourceOwner
		}
		if err := os.Link(name, p.filename); err != nil {
			if errors.Is(err, os.ErrExist) {
				return false, ErrResourceOwner
			}
			return false, ErrPlatformFile
		}
	} else {
		// 更新只对仍为同一原物理文件、且具有本部署标记的资源提交。
		if current == nil || !os.SameFile(previous, current) {
			return false, ErrResourceOwner
		}
		if err := os.Rename(name, p.filename); err != nil {
			return false, ErrPlatformFile
		}
	}
	parent, err := os.Open(directory)
	if err != nil {
		return true, ErrPlatformFile
	}
	defer parent.Close()
	if err := parent.Sync(); err != nil {
		return true, ErrPlatformFile
	}
	return true, nil
}

// ownedFile 业务作用：在任何替换前确认当前目标是本部署已经标记的普通文件。
// 参数说明: 无。
// 返回：原物理文件凭证或当前缺席；符号链接、陌生标记或读期间换代时拒绝。
func (p *PrometheusPublisher) ownedFile() (os.FileInfo, error) {
	info, err := os.Lstat(p.filename)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, ErrPlatformFile
	}
	if !info.Mode().IsRegular() {
		return nil, ErrResourceOwner
	}
	file, err := openPlatformFileRead(p.filename)
	if err != nil {
		return nil, ErrPlatformFile
	}
	defer file.Close()
	actual, err := file.Stat()
	if err != nil || !os.SameFile(actual, info) {
		return nil, ErrResourceOwner
	}
	marker := make([]byte, len(p.marker))
	if _, err := io.ReadFull(file, marker); err != nil || !bytes.Equal(marker, p.marker) {
		return nil, ErrResourceOwner
	}
	return actual, nil
}

// String 业务作用：发布者诊断只显示固定类型，不展开文件和 reload 地址。
// 参数说明: 无。
// 返回：安全类型文本。
func (p PrometheusPublisher) String() string {
	return "nametrics_platform.PrometheusPublisher"
}

// GoString 业务作用：详细诊断仍使用固定类型名称。
// 参数说明: 无。
// 返回：不带平台地址或原配置的文本。
func (p PrometheusPublisher) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化诊断展开发布配置或端点。
// 参数说明: 无。
// 返回：安全类型字符串值。
func (p PrometheusPublisher) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
