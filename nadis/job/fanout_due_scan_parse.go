package job

import (
	"strconv"
	"strings"
)

// parseFanoutDueScan 业务作用：完整核对固定四组候选与同次原桶时刻，拒绝污染、额外字段或相互矛盾的恢复材料。
// 参数说明：
// - raw：一次只读扫描的完整原回复。
// - bucket：冻结调用寻址桶，成员不能来自其它桶。
// - limit：本次每组请求上限，分配和解释都不得扩大。
// 返回：全部头和四组有效时交付私有快照；任何拒绝都不交部分候选，不改变持久账。
func (s *layoutState) parseFanoutDueScan(raw any, bucket, limit uint32) (*FanoutDueSnapshot, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) < 10 || len(fields) > 10+8*int(limit) {
		return nil, ErrFanoutDueScanRecord
	}
	now, err := fanoutDueNumber(fields[0])
	if err != nil || now <= 0 {
		return nil, ErrFanoutDueScanRecord
	}
	count, err := fanoutDueNumber(fields[1])
	if err != nil {
		return nil, err
	}
	v := &FanoutDueDescription{
		Qualifier: s.source.qualifier,
		Namespace: s.keyspace.config.Namespace,
		Bucket:    bucket,
		RedisNow:  now,
		RootCount: count,
	}
	cursor := 2
	var gc FanoutDueIndex
	for position, index := range []*FanoutDueIndex{&v.Receipts, &v.Ready, &v.Leases, &gc} {
		if err := s.parseFanoutDueIndex(fields, &cursor, index, bucket, limit, now, position == 3); err != nil {
			return nil, err
		}
	}
	v.GC.HasNext, v.GC.NextDueAt = gc.HasNext, gc.NextDueAt
	v.GC.Entries = make([]FanoutDueRootEntry, len(gc.Entries))
	for i, entry := range gc.Entries {
		v.GC.Entries[i] = FanoutDueRootEntry{
			FanoutID: entry.FanoutID,
			DueAt:    entry.DueAt,
		}
	}
	if cursor != len(fields) {
		return nil, ErrFanoutDueScanRecord
	}
	return &FanoutDueSnapshot{description: v}, nil
}

// parseFanoutDueIndex 业务作用：在实际回复和请求数量内解释一组索引，保留Redis同分数字典序与完整原寻址域。
// 参数说明：
// - fields：同次扫描完整字段，不按远端count无条件分配。
// - cursor：当前组的开始位置，成功后移到下一组。
// - index：仅在整个快照完整有效后才向宿主交付的私有组。
// - bucket：原寻址桶，禁止成员跨桶混入。
// - limit：本组最大候选数量。
// - now：四组共享的已验证服务端时刻。
// - rootOnly：GC使用纯根身份，其它三组使用分片身份，不能相互替代。
// 返回：完整有序且自洽时nil；重复、污染、未到期、最小值不符或截断整体拒绝。
func (s *layoutState) parseFanoutDueIndex(fields []any, cursor *int, index *FanoutDueIndex, bucket, limit uint32, now int64, rootOnly bool) error {
	if len(fields)-*cursor < 2 {
		return ErrFanoutDueScanRecord
	}
	next, ok := fields[*cursor].(string)
	if !ok || len(next) > 16 {
		return ErrFanoutDueScanRecord
	}
	var err error
	index.HasNext = next != ""
	if index.HasNext {
		index.NextDueAt, err = fanoutDueNumber(next)
		if err != nil {
			return err
		}
	}
	count, err := fanoutDueNumber(fields[*cursor+1])
	*cursor += 2
	// 数量须同时由请求上限及实际成对字段支撑，避免不可信计数扩大分配。
	if err != nil || count > int64(limit) || count > int64((len(fields)-*cursor)/2) {
		return ErrFanoutDueScanRecord
	}
	index.Entries = make([]FanoutDueEntry, 0, int(count))
	seen := make(map[string]bool, int(count))
	previous := ""
	for range int(count) {
		member, ok := fields[*cursor].(string)
		if !ok || len(member) < 32 || len(member) > 52 || !canonicalRunID(member[:32]) {
			return ErrFanoutDueScanRecord
		}
		var seq int64
		// 清理索引定位整根，只有其余索引可携带seq，避免把分片误认成可清理桶。
		if rootOnly {
			if len(member) != 32 {
				return ErrFanoutDueScanRecord
			}
		} else {
			if len(member) < 34 || member[32] != ':' {
				return ErrFanoutDueScanRecord
			}
			var parseErr error
			seq, parseErr = strconv.ParseInt(member[33:], 10, 64)
			if parseErr != nil || seq < 0 || strconv.FormatInt(seq, 10) != member[33:] {
				return ErrFanoutDueScanRecord
			}
		}
		actual, err := (&Keyspace{state: s.keyspace}).FanoutBucket(member[:32])
		if err != nil || actual != bucket || seen[member] {
			return ErrFanoutDueScanRecord
		}
		score, err := fanoutDueNumber(fields[*cursor+1])
		if err != nil || score > now {
			return ErrFanoutDueScanRecord
		}
		if len(index.Entries) > 0 {
			last := index.Entries[len(index.Entries)-1]
			if last.DueAt > score || last.DueAt == score && previous >= member {
				return ErrFanoutDueScanRecord
			}
		}
		seen[member] = true
		previous = member
		index.Entries = append(index.Entries, FanoutDueEntry{
			FanoutID: strings.Clone(member[:32]),
			Seq:      seq,
			DueAt:    score,
		})
		*cursor += 2
	}
	if len(index.Entries) > 0 && (!index.HasNext || index.NextDueAt != index.Entries[0].DueAt) || len(index.Entries) == 0 && index.HasNext && index.NextDueAt <= now {
		return ErrFanoutDueScanRecord
	}
	return nil
}

// fanoutDueNumber 业务作用：只接纳规范十进制安全整数，避免科学计数、空值或浮点误差被解释为期限事实。
// 参数说明：
// - raw：脚本中的单个明确非空数值字段。
// 返回：0至MaxPersistentInteger时成功，其它类型、符号、格式或范围固定拒绝。
func fanoutDueNumber(raw any) (int64, error) {
	text, ok := raw.(string)
	if !ok || len(text) == 0 || len(text) > 16 {
		return 0, ErrFanoutDueScanRecord
	}
	value, err := runRecordInteger(text)
	if err != nil {
		return 0, ErrFanoutDueScanRecord
	}
	return value, nil
}
