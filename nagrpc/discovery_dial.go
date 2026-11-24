package nagrpc

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
)

var (
	ErrDiscoveryInstance = errors.New("nagrpc: invalid gRPC discovery instance")
	ErrDiscoveryTLS      = errors.New("nagrpc: gRPC discovery TLS policy rejected")
	ErrDiscoveryDial     = errors.New("nagrpc: gRPC discovery transport could not connect")
)

// DiscoveryInstance 保存注册来源中已选中的一个实例。
type DiscoveryInstance struct {
	Host     string
	Port     uint16
	Metadata map[string]string
}

// DiscoveryProtocol 同时固定协议身份和 TLS 模式。显式协议使用实例原端口。
type DiscoveryProtocol struct {
	Authority string
	TLSMode   TLSMode
}

// DiscoveryDialOptions 冻结一个已选实例的传输信任。Protocol 为空时使用 nasa.grpc.* 元数据。
type DiscoveryDialOptions struct {
	Protocol           *DiscoveryProtocol
	TLS                *tls.Config
	AllowedAuthorities []string
}

// DiscoveryDialPlan 固定拨号目标、协议 authority 及建立连接所用的凭证。
type DiscoveryDialPlan struct {
	address   string
	authority string
	creds     credentials.TransportCredentials
}

// NewDiscoveryDialPlan 业务作用：从已选实例固定唯一协议来源，复验真实端口和拨号信任。
// 参数说明：
// - instance：注册来源投影的单个实例，其元数据在构造期间保持稳定。
// - options：显式协议或元数据、TLS 验证策略及可信 authority。私钥和可信回调须在通道使用期间保持稳定。
// 返回：完成内存校验的计划。无效实例、冲突来源或 TLS 策略不符时拒绝，不建立连接。
func NewDiscoveryDialPlan(instance DiscoveryInstance, options DiscoveryDialOptions) (*DiscoveryDialPlan, error) {
	host, err := NormalizeAuthority(instance.Host)
	if err != nil {
		return nil, ErrDiscoveryInstance
	}
	protocol, port, err := selectDiscoveryProtocol(instance, options.Protocol)
	if err != nil {
		return nil, err
	}
	authority, err := NormalizeAuthority(protocol.Authority)
	if err != nil {
		return nil, err
	}
	creds, err := discoveryCredentials(authority, protocol.TLSMode, options.TLS, options.AllowedAuthorities)
	if err != nil {
		return nil, err
	}
	if address, err := netip.ParseAddr(authority); err == nil && address.Is6() {
		authority = "[" + authority + "]"
	}
	return &DiscoveryDialPlan{
		address:   net.JoinHostPort(host, strconv.Itoa(int(port))),
		authority: authority,
		creds:     creds,
	}, nil
}

// selectDiscoveryProtocol 业务作用：让端口、authority 与 TLS 模式来自同一可信声明，拒绝跨来源拼接。
// 参数说明：
// - instance：已选注册实例及其完整协议元数据。
// - explicit：与该客户端绑定的显式协议，空值要求注册来源声明 gRPC。
// 返回：单一来源的候选协议和非零端口。缺失或冲突的协议来源拒绝。
func selectDiscoveryProtocol(instance DiscoveryInstance, explicit *DiscoveryProtocol) (DiscoveryProtocol, uint16, error) {
	if explicit != nil {
		// 任何同族元数据都可能覆盖传输身份，使用显式协议时整族互斥。
		for key := range instance.Metadata {
			if strings.HasPrefix(key, "nasa.grpc.") {
				return DiscoveryProtocol{}, 0, ErrDiscoveryInstance
			}
		}
		if instance.Port == 0 {
			return DiscoveryProtocol{}, 0, ErrDiscoveryInstance
		}
		return *explicit, instance.Port, nil
	}
	port, err := strconv.ParseUint(instance.Metadata[discoveryPortKey], 10, 16)
	if err != nil || port == 0 || instance.Metadata[discoveryProtocolKey] != "grpc" {
		return DiscoveryProtocol{}, 0, ErrDiscoveryInstance
	}
	return DiscoveryProtocol{
		Authority: instance.Metadata[discoveryAuthorityKey],
		TLSMode:   TLSMode(instance.Metadata[discoveryTLSModeKey]),
	}, uint16(port), nil
}

// Dial 业务作用：建立当前计划固定目标的 TCP、TLS 和 HTTP/2 通道，握手就绪后才交付给生成客户端。
// 参数说明：
// - ctx：本次握手的取消和总期限。
// 返回：原通道交由调用方关闭。失败或取消时关闭已取得的通道并返回固定错误或原取消原因。
func (p *DiscoveryDialPlan) Dial(ctx context.Context) (*grpc.ClientConn, error) {
	if p == nil || p.creds == nil || ctx == nil {
		return nil, ErrDiscoveryInstance
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient("passthrough:///"+p.address,
		grpc.WithTransportCredentials(p.creds.Clone()),
		grpc.WithAuthority(p.authority),
		grpc.WithNoProxy(),
		grpc.WithDisableServiceConfig(),
		grpc.WithDisableRetry(),
	)
	if err != nil {
		return nil, ErrDiscoveryDial
	}
	delivered := false
	defer func() {
		if !delivered {
			_ = conn.Close()
		}
	}()
	conn.Connect()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		state := conn.GetState()
		switch state {
		case connectivity.Ready:
			// 握手失败或预算耗尽的连接始终由本调用关闭，调用方只接手已就绪的通道。
			delivered = true
			return conn, nil
		case connectivity.TransientFailure, connectivity.Shutdown:
			return nil, ErrDiscoveryDial
		}
		conn.WaitForStateChange(ctx, state)
	}
}
