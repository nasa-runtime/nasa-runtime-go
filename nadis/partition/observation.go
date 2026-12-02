package partition

import "slices"

// Observation 是当前执行域的本地分区与共享预算快照。
type Observation struct {
	Group      string
	Partitions uint32
	Claimed    []uint32
	Closing    bool
	Truncated  bool
	Budget     SourceBudgetSnapshot
}

// Observe 业务作用：读取本组实际持有的分区与共享工作余额，避免状态诊断查询 Redis。
// 参数说明：
// - limit：允许返回的分区数量。非正值只观察总体状态。
// 返回：独立有界快照。原分区的命令资格仍必须通过任期复验。
func (c *PollCoordinator) Observe(limit int) Observation {
	if c == nil {
		return Observation{}
	}
	claimed := c.snapshotClaimed()
	slices.Sort(claimed)
	n := min(max(0, limit), len(claimed))
	return Observation{
		Group:      c.layout.Group(),
		Partitions: c.count,
		Claimed:    claimed[:n:n],
		Closing:    c.closing.Load(),
		Truncated:  n < len(claimed),
		Budget:     c.sourceBudget.Snapshot(),
	}
}
