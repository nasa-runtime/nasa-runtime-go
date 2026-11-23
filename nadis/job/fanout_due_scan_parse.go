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
	for _, index := range []*FanoutDueIndex{&v.Receipts, &v.Ready, &v.Leases} {
		if err := s.parseFanoutDueIndex(fields, &cursor, index, bucket, limit, now, false); err != nil {
			return nil, err
		}
	}
	v.GC, err = s.parseFanoutDueRootIndex(fields, &cursor, bucket, limit, now)
	if err != nil {
		return nil, err
	}
	if cursor != len(fields) {
		return nil, ErrFanoutDueScanRecord
	}
	return &FanoutDueSnapshot{
		layout:      s,
		description: v,
	}, nil
}

// parseFanoutWatchDueScan 业务作用：在根看门狗的同次观察内核对根总数、最小分数与原桶到期成员。
// 参数说明：
// - raw：一次 roots/watch 扫描的完整回执。
// - bucket：原冻结桶，成员必须属于此寻址域。
// - limit：本次候选上限。
// 返回：完整可复验的根候选快照；数量、成员或分数存在冲突则拒绝整个快照。
func (s *layoutState) parseFanoutWatchDueScan(raw any, bucket, limit uint32) (*FanoutWatchDueSnapshot, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) < 4 || len(fields) > 4+2*int(limit) {
		return nil, ErrFanoutDueScanRecord
	}
	now, err := fanoutDueNumber(fields[0])
	if err != nil || now <= 0 {
		return nil, ErrFanoutDueScanRecord
	}
	total, err := fanoutDueNumber(fields[1])
	if err != nil {
		return nil, err
	}
	cursor := 2
	roots, err := s.parseFanoutDueRootIndex(fields, &cursor, bucket, limit, now)
	if err != nil || cursor != len(fields) || int64(len(roots.Entries)) > total || roots.HasNext != (total > 0) {
		return nil, ErrFanoutDueScanRecord
	}
	return &FanoutWatchDueSnapshot{
		layout: s,
		description: &FanoutWatchDueDescription{
			Qualifier: s.source.qualifier,
			Namespace: s.keyspace.config.Namespace,
			Bucket:    bucket,
			RedisNow:  now,
			RootCount: total,
			Roots:     roots,
		},
	}, nil
}

// parseFanoutDueRootIndex 业务作用：用共同成员和分数门禁解释 GC 或根看门狗坐标，禁止把分片成员当整根使用。
// 参数说明：
// - fields：原扫描回执，游标定位当前组。
// - cursor：当前组的位置，完整解释后推进到下一组。
// - bucket：原冻结桶。
// - limit：当前组最大候选数量。
// - now：同一次扫描的服务端时刻。
// 返回：只有完整且有序的纯根坐标可形成根索引，失败不返回部分候选。
func (s *layoutState) parseFanoutDueRootIndex(fields []any, cursor *int, bucket, limit uint32, now int64) (FanoutDueRootIndex, error) {
	var raw FanoutDueIndex
	if err := s.parseFanoutDueIndex(fields, cursor, &raw, bucket, limit, now, true); err != nil {
		return FanoutDueRootIndex{}, err
	}
	index := FanoutDueRootIndex{
		HasNext:   raw.HasNext,
		NextDueAt: raw.NextDueAt,
		Entries:   make([]FanoutDueRootEntry, len(raw.Entries)),
	}
	for i, entry := range raw.Entries {
		index.Entries[i] = FanoutDueRootEntry{
			FanoutID: entry.FanoutID,
			DueAt:    entry.DueAt,
		}
	}
	return index, nil
}

// parseFanoutDueIndex 业务作用：在实际回复和请求数量内解释一组索引，保留Redis同分数字典序与完整原寻址域。
// 参数说明：
// - fields：同次扫描完整字段，不按远端count无条件分配。
// - cursor：当前组的开始位置，成功后移到下一组。
// - index：仅在整个快照完整有效后才向宿主交付的私有组。
// - bucket：原寻址桶，禁止成员跨桶混入。
// - limit：本组最大候选数量。
// - now：四组共享的已验证服务端时刻。
// - rootOnly：根看门狗和GC使用纯根身份，收据、Ready和租约使用分片身份。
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
		// 根索引定位整根，不能把带有seq的分片成员解释为看门狗或清理坐标。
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
