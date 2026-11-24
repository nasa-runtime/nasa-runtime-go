package nadisc_consul

import (
	"context"
	"net/url"
	"strconv"
	"time"

	"nasa/nadisc"
)

// IndexNotice 报告 Consul 阻塞查询的索引关系，供观察者安排完整回读。
type IndexNotice uint8

const (
	IndexUnchanged IndexNotice = iota
	IndexAdvanced
	IndexReset
)

// ChangeWaitTimeout 业务作用：提供阻塞查询需要的完整客户端预算，包括服务端等待余量和短请求期限。
// 参数说明: 无。
// 返回：已冻结的最大等待期限；没有配置有效来源时返回零值。
func (p *Provider) ChangeWaitTimeout() time.Duration {
	if p == nil || p.client == nil {
		return 0
	}
	return p.options.Timeout + 2*p.options.BlockingWait
}

// AwaitChanges 业务作用：让共享发现连接使用本来源完整快照的索引等待通知，下一轮仍进行一致读。
// 参数说明：
// - ctx：共享观察器的本次等待期限。
// - service：返回该游标的同一授权别名。
// - cursor：由本来源交付的无符号 Consul 索引文本。
// 返回：取得有效索引通知时成功。非法游标、权限和实际传输错误保留原分类。
func (p *Provider) AwaitChanges(ctx context.Context, service, cursor string) error {
	index, err := strconv.ParseUint(cursor, 10, 64)
	if err != nil {
		return nadisc.ErrEvidence
	}
	_, err = p.WaitForChange(ctx, service, index)
	return err
}

// WaitForChange 业务作用：以同一服务的完整一致读索引等待 Consul 通知，避免从阻塞应答刷新业务健康。
// 参数说明：
// - ctx：调用方的等待和取消预算。
// - service：产生原索引的授权别名。
// - index：从 ObserveIndexed 取得的完整快照索引。
// 返回：索引相同、前进或回退的通知，无业务实例和健康期限。遇到回退应重新进行无索引的一致读。
func (p *Provider) WaitForChange(ctx context.Context, service string, index uint64) (IndexNotice, error) {
	if p == nil || p.client == nil || ctx == nil {
		return IndexUnchanged, nadisc.ErrConfig
	}
	name, exists := p.options.Services[service]
	if !exists {
		// 只有当前等待服务的显式读取资格才能开启长请求。
		return IndexUnchanged, nadisc.ErrAuthority
	}
	ctx, cancel := context.WithTimeout(ctx, p.ChangeWaitTimeout())
	defer cancel()
	// 零索引会立即返回，使用 1 可让空目录同样进入等待。
	requested := max(index, 1)
	_, next, err := p.healthRequest(ctx, p.options.WatchClient, name, url.Values{
		"index": {strconv.FormatUint(requested, 10)},
		"wait":  {strconv.FormatInt(p.options.BlockingWait.Milliseconds(), 10) + "ms"},
	})
	if err != nil {
		return IndexUnchanged, err
	}
	if next < requested {
		// 索引回退后旧等待点可能长期不可达，通知调用方重新取得完整快照。
		return IndexReset, nil
	}
	if next > requested {
		return IndexAdvanced, nil
	}
	return IndexUnchanged, nil
}
