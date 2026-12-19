package job

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

type fanoutReadAttempt struct {
	context.Context
	verb            string
	ordinaryPeer    netip.AddrPort
	dnsLookup       *fanoutReadDNSLookup
	resolvedPeers   []netip.Addr
	resolvedPort    uint16
	encoded         atomic.Bool
	preEncodeTimeNs atomic.Int64
	writeTimeNs     atomic.Int64
	readTimeNs      atomic.Int64
}

type fanoutReadDNSLookup struct {
	cluster   *redis.ClusterClient
	node      *redis.Client
	key       string
	port      uint16
	cancel    context.CancelFunc
	addresses <-chan []netip.Addr
	confirmed bool
}

// String 业务作用：供 Redis 客户端识别原只读命令并保留其路由。
// 参数说明: 无。
// 返回：固定的命令动词，读取名称本身不提供已取得物理连接的证据。
func (a *fanoutReadAttempt) String() string {
	return a.verb
}

// MarshalBinary 业务作用：在本命令进入 RESP 编码时确认写阶段，复验所选 Cluster 路由的 DNS 证据。
// 参数说明: 无。
// 返回：原 RESP 动词，并保留设置本命令写截止时的时刻。
func (a *fanoutReadAttempt) MarshalBinary() ([]byte, error) {
	// SDK 已取得并初始化连接，且在本命令编码前最后一次查询期限用于设置写截止。只在本命令确实进入编码后采用这笔证据。
	a.writeTimeNs.Store(a.preEncodeTimeNs.Load())
	if lookup := a.dnsLookup; lookup != nil && a.Context.Err() == nil {
		// SDK 已经选择节点并取得连接，此时复验现有槽路由，避免拓扑变化后使用先前节点的 DNS 答案。
		node, err := lookup.cluster.MasterForKey(a.Context, lookup.key)
		lookup.confirmed = err == nil && node == lookup.node
	}
	a.encoded.Store(true)
	return []byte(a.verb), nil
}

// Deadline 业务作用：记录 go-redis 计算本命令读写截止时查询原调用窗口的时刻。
// 参数说明: 无。
// 返回：原上下文的截止。编码前暂存最近一次查询，编码后仅保留第一次查询。
func (a *fanoutReadAttempt) Deadline() (time.Time, bool) {
	if !a.encoded.Load() {
		a.preEncodeTimeNs.Store(time.Now().UnixNano())
	} else if a.readTimeNs.Load() == 0 {
		// SDK 刷新完整请求后才查询读截止。后续查询不能延长本次读取的独立预算。
		a.readTimeNs.CompareAndSwap(0, time.Now().UnixNano())
	}
	return a.Context.Deadline()
}

// newFanoutReadAttempt 业务作用：在借出连接前为本条命令保留原目标主节点已退出维护模式的证据。
// 参数说明：
// - ctx：本次实际调用的原窗口，路由观察也消耗该窗口。
// - verb：发送至 Redis 的只读命令动词。
// - key：原只读命令的第一个路由键。
// 返回：私有传输证据。相关 Cluster 路由观察失败时保留原错误，不发送命令。
func (s *sourceState) newFanoutReadAttempt(ctx context.Context, verb, key string) (*fanoutReadAttempt, error) {
	started := time.Now()
	attempt := &fanoutReadAttempt{
		Context: ctx,
		verb:    verb,
	}
	cluster, ok := s.client.(*redis.ClusterClient)
	if !ok || key == "" {
		return attempt, nil
	}
	options := cluster.Options()
	mode, maintenance := fanoutClusterMaintenance(options)
	deadline, bounded := ctx.Deadline()
	if mode != maintnotifications.ModeAuto || maintenance >= max(options.ReadTimeout, options.WriteTimeout) ||
		!bounded || deadline.Before(started.Add(maintenance)) {
		return attempt, nil
	}
	// 只有较短的维护预算可能改变结论时才查询原主节点。须在借出连接前取证，因为自动降级期间已借出的旧连接可继续使用维护预算。
	node, err := cluster.MasterForKey(ctx, key)
	if err != nil {
		return attempt, err
	}
	if node.GetMaintNotificationsManager() == nil {
		// 原 Cluster 客户端仍执行实际路由和中间件。仅在 socket 错误指向这个可核对的端点时使用该快照。
		address := node.Options().Addr
		attempt.ordinaryPeer = fanoutClusterPeer(address)
		if !attempt.ordinaryPeer.IsValid() {
			attempt.startDNSLookup(cluster, node, key, address)
		}
	}
	return attempt, nil
}

// fanoutClusterPeer 业务作用：保留 SDK 选中节点可以直接核对的 TCP 端点，限定位址不明确时可用于截止归属的证据。
// 参数说明：
// - address：所选节点实际拨号地址。ClusterSlots 的本机地址可能被 SDK 规范成仅含端口。
// 返回：规范数字端点。空主机仅用于匹配同端口回环，域名交由调用方在原窗口内额外取证。
func fanoutClusterPeer(address string) netip.AddrPort {
	if port, ok := strings.CutPrefix(address, ":"); ok {
		address = "[::]:" + port
	}
	peer, err := netip.ParseAddrPort(address)
	if err != nil {
		return netip.AddrPort{}
	}
	return netip.AddrPortFrom(peer.Addr().Unmap(), peer.Port())
}

// startDNSLookup 业务作用：为已经降级的 Cluster 主节点观察域名对应的候选 IP，保留原连接池和命令路径。
// 参数说明：
// - cluster：原借用的 Cluster 客户端。
// - node：取得连接前已确认退出维护模式的主节点。
// - key：用于复验同一槽路由的首键。
// - address：所选节点的实际配置地址。
// 返回：无。解析与原命令并行并受原期限约束，解析失败不生成端点证据。
func (a *fanoutReadAttempt) startDNSLookup(cluster *redis.ClusterClient, node *redis.Client, key, address string) {
	host, textPort, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return
	}
	port, err := strconv.ParseUint(textPort, 10, 16)
	if err != nil || port == 0 {
		return
	}
	ctx, cancel := context.WithCancel(a.Context)
	addresses := make(chan []netip.Addr, 1)
	a.dnsLookup = &fanoutReadDNSLookup{
		cluster:   cluster,
		node:      node,
		key:       key,
		port:      uint16(port),
		cancel:    cancel,
		addresses: addresses,
	}
	// 连接池可复用已经建立的连接。额外的证据查询不能阻塞实际发出命令，也不能在截止后开始。
	go func() {
		var ips []netip.Addr
		if ctx.Err() == nil {
			if resolved, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host); err == nil {
				ips = resolved
			}
		}
		addresses <- ips
	}()
}

// finishDNSLookup 业务作用：结束该次只读操作拥有的地址查询，只采用与原槽路由一致且已有结果的对端证据。
// 参数说明: 无。
// 返回：无。取消尚未完成的查询并等待它退出，重复调用不影响已保存的证据。
func (a *fanoutReadAttempt) finishDNSLookup() {
	lookup := a.dnsLookup
	if lookup == nil {
		return
	}
	a.dnsLookup = nil
	lookup.cancel()
	ips := <-lookup.addresses
	if lookup.confirmed && len(ips) > 0 {
		a.resolvedPeers = ips
		a.resolvedPort = lookup.port
	}
}

// matchesOrdinaryPeer 业务作用：用内核错误的 TCP 对端核验已降级节点，避免把其他连接的独立超时归为原提示到期。
// 参数说明：
// - address：内核网络错误提供的实际远端地址。
// 返回：数字端点或当前调用解析的 IP 与端口同时匹配时为 true，缺少证据时为 false。
func (a *fanoutReadAttempt) matchesOrdinaryPeer(address net.Addr) bool {
	peer, ok := address.(*net.TCPAddr)
	if !ok || peer == nil {
		return false
	}
	remote := peer.AddrPort()
	ip := remote.Addr().Unmap()
	if a.resolvedPort == remote.Port() {
		for _, resolved := range a.resolvedPeers {
			if resolved.Unmap() == ip {
				return true
			}
		}
	}
	if !a.ordinaryPeer.IsValid() || a.ordinaryPeer.Port() != remote.Port() {
		return false
	}
	expected := a.ordinaryPeer.Addr()
	// 空主机和未指定 IP 的 TCP 拨号使用本机回环地址。
	local := expected.IsUnspecified() && (ip == netip.AddrFrom4([4]byte{127, 0, 0, 1}) || ip == netip.IPv6Loopback())
	return expected == ip || local
}

// fanoutClusterMaintenance 业务作用：按节点工厂实际继承的协议与默认值确定 Cluster 可能使用的维护预算。
// 参数说明：
// - options：原借用 Cluster 客户端的稳定选项。各节点在初始化时复制并规范这些配置。
// 返回：可用的维护模式和预算。协议不支持维护通知或显式禁用时返回禁用及零预算。
func fanoutClusterMaintenance(options *redis.ClusterOptions) (maintnotifications.Mode, time.Duration) {
	config := options.MaintNotificationsConfig
	if options.Protocol >= 2 && options.Protocol != 3 || config != nil && config.Mode == maintnotifications.ModeDisabled {
		return maintnotifications.ModeDisabled, 0
	}
	defaults := maintnotifications.DefaultConfig()
	mode, budget := defaults.Mode, defaults.RelaxedTimeout
	if config != nil {
		if config.Mode != "" {
			mode = config.Mode
		}
		if config.RelaxedTimeout > 0 {
			budget = config.RelaxedTimeout
		}
	}
	return mode, budget
}

// evalFanoutRead 业务作用：从原来源发出只读脚本，并为当前一次物理调用保留独立的截止证据。
// 参数说明：
// - ctx：本次只读 RPC 的实际调用窗口。
// - script：只读裁决脚本。
// - keys：原同槽键，决定脚本路由。
// - args：原脚本参数。
// 返回：实际回执、逐命令传输证据及原客户端错误，保持池、Cluster 路由和中间件。
func (s *sourceState) evalFanoutRead(ctx context.Context, script string, keys []string, args ...any) (any, *fanoutReadAttempt, error) {
	var key string
	if len(keys) != 0 {
		key = keys[0]
	}
	attempt, err := s.newFanoutReadAttempt(ctx, "eval", key)
	if err != nil {
		return nil, attempt, err
	}
	defer attempt.finishDNSLookup()
	raw, err := evalFanoutCommand(attempt, s.client, attempt, script, keys, args)
	return raw, attempt, err
}

// fanoutReadError 业务作用：在只读命令返回处保留来源错误，供通知监督识别原提示到期。
// 参数说明：
// - ctx：实际发出此读命令的有界上下文。
// - attempt：本命令实际读写阶段与所用节点的截止证据。
// - commandErr：真实客户端返回的错误。
// - failure：本读阶段允许暴露的固定来源错误。
// 返回：读命令成功且上下文有效时为 nil。可归属本次上下文时返回 ErrLayoutContext，其他读失败保留原阶段分类。
func (s *sourceState) fanoutReadError(ctx context.Context, attempt *fanoutReadAttempt, commandErr, failure error) error {
	cause := ctx.Err()
	if commandErr == nil {
		if cause != nil {
			return ErrLayoutContext
		}
		return nil
	}
	if cause != nil && errors.Is(commandErr, cause) {
		return ErrLayoutContext
	}
	if cause != context.Canceled && s.fanoutReadSocketDeadline(ctx, attempt, commandErr) {
		return ErrLayoutContext
	}
	return failure
}

// fanoutReadSocketDeadline 业务作用：识别 go-redis 按上下文设置的 socket 截止，保留独立传输失败的监督责任。
// 参数说明：
// - ctx：实际读命令的上下文。
// - attempt：本命令借用连接后计算写截止、写出后计算读截止的时刻及可核对的节点维护证据。
// - err：原网络错误，调用方已排除明确取消。
// 返回：仅在内核读写截止已到且上下文明确早于独立读写预算时为 true。
func (s *sourceState) fanoutReadSocketDeadline(ctx context.Context, attempt *fanoutReadAttempt, err error) bool {
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Now().Before(deadline) || !errors.Is(err, os.ErrDeadlineExceeded) {
		return false
	}
	var socket *net.OpError
	if !errors.As(err, &socket) || (socket.Op != "read" && socket.Op != "write") {
		return false
	}
	var readTimeout, writeTimeout, maintenanceTimeout time.Duration
	switch client := s.client.(type) {
	case *redis.Client:
		options := client.Options()
		readTimeout, writeTimeout = options.ReadTimeout, options.WriteTimeout
		// 单机以 SDK 同步的管理器判断能否应用维护预算，避免读取握手自动降级时会改写的 Mode。
		if options.MaintNotificationsConfig != nil && client.GetMaintNotificationsManager() != nil {
			maintenanceTimeout = options.MaintNotificationsConfig.RelaxedTimeout
		}
	case *redis.ClusterClient:
		options := client.Options()
		readTimeout, writeTimeout = options.ReadTimeout, options.WriteTimeout
		_, maintenanceTimeout = fanoutClusterMaintenance(options)
		// 路由变化、地址无法核对或节点仍可能使用维护预算时，保留较早的独立截止作为保护依据。
		if attempt.matchesOrdinaryPeer(socket.Addr) {
			maintenanceTimeout = 0
		}
	}
	phaseTimeNs, transport := attempt.writeTimeNs.Load(), writeTimeout
	if socket.Op == "read" {
		phaseTimeNs, transport = attempt.readTimeNs.Load(), readTimeout
	}
	if phaseTimeNs == 0 {
		// 缺少本命令读写阶段的证据时，初始化连接等来源错误交由监督处理。
		return false
	}
	if maintenanceTimeout > 0 {
		transport = min(transport, maintenanceTimeout)
	}
	// 较短的独立预算即使被上层延迟交付，也继续归为来源故障。
	return transport > 0 && deadline.Before(time.Unix(0, phaseTimeNs).Add(transport))
}
