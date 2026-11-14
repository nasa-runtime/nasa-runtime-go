package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"math"

	"nasa/nalog"
)

var ErrStoragePressure = errors.New("natx-sqlite: storage pressure rejects writes")
var ErrStorageObservation = errors.New("natx-sqlite: storage status unavailable")

type StoragePressure uint8

const (
	StorageHealthy StoragePressure = iota
	StorageLowSpace
	StorageWALLimit
	StorageUnavailable
)

type StorageSnapshot struct {
	Observed          bool
	Sequence          uint64
	AvailableBytes    uint64
	WALBytes          uint64
	Pressure          StoragePressure
	ObservationFailed bool
	Suppressed        [3]uint64
}

// checkStorage 业务作用：在业务step前采集原目录磁盘与WAL事实，压力只拒绝新写入，不删除日志或撤销真实清理权限。
// 参数说明：
// - write：实际编译结果是否可能写入，不根据SQL文本或调用方的声明猜测。
// 返回：读取在已知压力下仍允许，统计失证时固定拒绝；身份失败先停止来源，旧采样不覆盖后来已发布事实。
func (s *dataSourceState) checkStorage(write bool) error {
	s.mu.Lock()
	exhausted := s.storageSequence == math.MaxUint64
	if !exhausted {
		s.storageSequence++
	}
	sequence := s.storageSequence
	s.mu.Unlock()
	var available, wal uint64
	err := ErrStorageObservation
	if !exhausted {
		err = s.file.state.verifyIdentity()
	}
	if err == nil {
		available, wal, err = s.file.state.files.storageStats()
	}
	if err == ErrFileIdentity {
		// 文件失权不能作为可自动恢复的空间压力处理，整个来源先保护，再记录本次采样失败。
		s.stop()
	}
	pressure := StorageHealthy
	if err != nil {
		pressure = StorageUnavailable
	} else if available < s.options.MinFreeBytes {
		pressure = StorageLowSpace
	} else if wal >= s.options.MaxWALBytes {
		pressure = StorageWALLimit
	}
	s.mu.Lock()
	published := sequence > s.storage.Sequence
	first := !s.storage.Observed
	var decisions [3]nalog.EventDecision
	if published {
		s.storage.Observed = true
		s.storage.Sequence = sequence
		s.storage.Pressure = pressure
		s.storage.ObservationFailed = err != nil
		if err == nil {
			s.storage.AvailableBytes, s.storage.WALBytes = available, wal
		}
		// 与状态发布同序裁决有限事件，旧健康日志即使迟到也不能重置后来压力的抑制窗口。
		if pressure == StorageHealthy {
			for index := range s.storageFaults {
				decisions[index] = s.storageFaults[index].Recovery()
			}
		} else {
			index := int(pressure) - 1
			decisions[index] = s.storageFaults[index].Failure()
		}
	}
	current := s.storage.Pressure
	s.mu.Unlock()
	if published {
		s.observeStorage(pressure, sequence, available, wal, first, decisions)
	}
	// 观测日志可能阻塞，返回业务准入之前再读取后来已发布事实，不能凭旧健康样本绕过已知压力。
	s.mu.Lock()
	current = s.storage.Pressure
	s.mu.Unlock()
	if err == ErrFileIdentity {
		return err
	}
	if pressure == StorageUnavailable || current == StorageUnavailable {
		return ErrStorageObservation
	}
	if write && (pressure != StorageHealthy || current != StorageHealthy) {
		return ErrStoragePressure
	}
	return nil
}

// observeStorage 业务作用：按来源固定三个压力类别记录初次事实、退让及恢复，不按文件名建立日志状态。
// 参数说明：
// - pressure：本次实际发布的固定压力类别。
// - sequence：采样开始时分配的原单调身份，用于关联并发输出顺序。
// - available：本次实际可用字节，失败时仅为零占位，快照保留前次成功值并标识失证。
// - wal：本次实际WAL字节，失败不当作WAL已清空。
// - first：是否首次发布来源存储状态。
// - decisions：与原状态发布同序固定的日志裁决，迟到输出不重新查询或清除后来事件窗口。
// 返回：压力WARN、失证ERROR、首次健康及恢复INFO，全部日志在控制锁外，不包含路径或OS错误正文。
func (s *dataSourceState) observeStorage(pressure StoragePressure, sequence, available, wal uint64, first bool, decisions [3]nalog.EventDecision) {
	if pressure != StorageHealthy {
		index := int(pressure) - 1
		level := slog.LevelWarn
		if pressure == StorageUnavailable {
			level = slog.LevelError
		}
		if decision := decisions[index]; decision.Emit {
			fileLogger.Log(context.Background(), level, "SQLite storage pressure observed", "operation", "storage_pressure", "source_id", s.identity.OwnerID, "sample_sequence", sequence, "pressure", pressure, "suppressed", decision.Suppressed)
		}
		return
	}
	if first {
		fileLogger.Info("SQLite storage status observed", "operation", "storage_observed", "source_id", s.identity.OwnerID, "sample_sequence", sequence, "available_bytes", available, "wal_bytes", wal)
	}
	for index, decision := range decisions {
		if decision.Emit {
			fileLogger.Info("SQLite storage pressure recovered", "operation", "storage_recovered", "source_id", s.identity.OwnerID, "sample_sequence", sequence, "pressure_category", index+1, "available_bytes", available, "wal_bytes", wal, "suppressed", decision.Suppressed)
		}
	}
}
