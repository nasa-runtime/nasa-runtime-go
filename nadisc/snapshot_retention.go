package nadisc

import (
	"runtime"
	"weak"
)

type snapshotRetention struct {
	charge *snapshotQuotaCharge
}

type snapshotQuotaCharge struct {
	owner     *ownerQuota
	instances int
	bytes     int
	retired   bool
}

// retain 业务作用：让所有外部快照和候选从同一份保留对象延长原证据的计费。
// 参数说明：
// - owner：该证据已经计入的共享资源池。
// 返回：原证据的独立存续责任，调用方持有观察锁。当前证据只计费一次。
func (d *snapshotData) retain(owner *ownerQuota) *snapshotRetention {
	if existing := d.retention.Value(); existing != nil {
		return existing
	}
	charge := &snapshotQuotaCharge{
		owner:     owner,
		instances: len(d.ordered),
		bytes:     d.bytes,
	}
	retention := &snapshotRetention{charge: charge}
	runtime.AddCleanup(retention, releaseRetiredSnapshot, charge)
	d.retention = weak.Make(retention)
	return retention
}

// releaseRetiredSnapshot 业务作用：最后一份外部引用回收后才归还退役快照的原共享额度。
// 参数说明：
// - charge：早于该保留对象冻结的独立额度。
// 返回：退役时扣除一次。当前观察仍持有证据时，额度继续由原观察负责。
func releaseRetiredSnapshot(charge *snapshotQuotaCharge) {
	q := charge.owner
	q.mu.Lock()
	defer q.mu.Unlock()
	if charge.retired {
		q.instances -= charge.instances
		q.bytes -= charge.bytes
	}
}
