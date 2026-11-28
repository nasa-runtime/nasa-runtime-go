package kafka

import (
	"time"

	"nasa/nafka"
)

const socketKafkaPollFreshness = 15 * time.Second

// Healthy 业务作用：为宿主采样完整 Kafka 长连接协议当前可用所需的契约及两个实际组的进展。
// 参数说明: 无。
// 返回：本运行体已开放，契约未失效，两个组当前分配完整且最近轮询仍有新鲜证据时为 true。
func (r *Runtime) Healthy() bool {
	if r == nil || r.source == nil {
		return false
	}
	r.mu.Lock()
	data := r.dataOwner
	ready := r.state == RuntimeRunning && r.audit.lastError == nil
	r.mu.Unlock()
	if !ready || data == nil {
		return false
	}
	r.control.mu.Lock()
	control := r.control.owner
	r.control.mu.Unlock()
	if control == nil {
		// 独立数据运行体没有控制组证据，不提供完整长连接集群就绪结论。
		return false
	}
	controlView, controlErr := control.Readiness(nafka.ConsumerReadyRequirement{MinPartitions: int(r.contract.Control.Partitions)})
	dataView, dataErr := data.Readiness(nafka.ConsumerReadyRequirement{MinPartitions: int(r.contract.Data.Partitions)})
	now := time.Now()
	if controlErr != nil || dataErr != nil || !freshSocketKafkaPoll(controlView, now) || !freshSocketKafkaPoll(dataView, now) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// 独立组状态采集期间契约可能失效，必须再次查看原生命周期及契约结论。
	return r.state == RuntimeRunning && r.audit.lastError == nil
}

// freshSocketKafkaPoll 业务作用：仅从同一组观察判断当前分配是否经过近期正常轮询。
// 参数说明：
// - status：原组的分配、保护和同代轮询时间。
// - now：两个组共用的比较时刻。
// 返回：实际就绪且轮询在有效窗口内时为 true。
func freshSocketKafkaPoll(status nafka.ConsumerReadyStatus, now time.Time) bool {
	last := status.Health.LastPollAt
	return status.Ready() && !last.IsZero() && !now.Before(last) && now.Sub(last) <= socketKafkaPollFreshness
}
