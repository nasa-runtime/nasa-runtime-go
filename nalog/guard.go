package nalog

import (
	"context"
	"errors"
)

// Guard 持有文件日志的真实执行责任，复制句柄共享相同 writer，不复制关闭锁。
type Guard struct {
	state *fileGuardState
}

type fileGuardState struct {
	writers []*asyncWriter
}

// FileLogSnapshot 按 info/error 顺序分别观察容量与结果，不构成多个文件之间的原子快照。
type FileLogSnapshot struct {
	Stopped   bool
	Drained   bool
	Info      FileWriterSnapshot
	ErrorFile *FileWriterSnapshot
}

// StopAdmission 业务作用：撤下仍属于本实例的文件输出，并同时停止全部 writer 准入。
// 参数说明: 无。
// 返回：幂等启动持续排干；旧 guard 不能撤下已经替换的新 writer，也不等待磁盘。
func (g *Guard) StopAdmission() {
	if g == nil || g.state == nil {
		return
	}
	for _, writer := range g.state.writers {
		// 只有相同指针仍在槽位中才撤下，旧实例的迟到关闭不能删除新实例输出权限。
		infoFileWriter.CompareAndSwap(writer, nil)
		errorFileWriter.CompareAndSwap(writer, nil)
		writer.stopAdmission()
	}
}

// Wait 业务作用：等待本实例全部写入和文件关闭实际结束，保留已知失败结果。
// 参数说明：
// - ctx：本次等待期限，超时后可重复调用；Wait 本身不停止准入。
// 返回：全部成功收尾时为 nil；写入/关闭失败或当前期限耗尽返回错误，未结束资源继续由原实例拥有。
func (g *Guard) Wait(ctx context.Context) error {
	if ctx == nil {
		return ErrLogContext
	}
	if g == nil || g.state == nil {
		return nil
	}
	var result error
	for _, writer := range g.state.writers {
		result = errors.Join(result, writer.wait(ctx))
		if !writer.snapshot().Drained {
			// 本次等待耗尽不提前撤销文件责任，其它 writer 已由 StopAdmission 独立持续排干。
			return result
		}
	}
	return result
}

// CloseContext 业务作用：停止全部文件准入并在调用期限内观察同一份持续排干。
// 参数说明：
// - ctx：调用方允许的等待预算，禁止从当前 writer 的执行中等待自身关闭。
// 返回：真实收尾结果；超时不表示写入或 Sync 已经结束，可以继续 Wait。
func (g *Guard) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return ErrLogContext
	}
	g.StopAdmission()
	return g.Wait(ctx)
}

// Close 业务作用：为无需等待期限的宿主保持同步关闭入口，直到全部文件真实收尾。
// 参数说明: 无。
// 返回：无返回值；已知失败仍保留在快照和 Wait 中，调用方需要处理错误时使用 CloseContext。
func (g *Guard) Close() {
	_ = g.CloseContext(context.Background())
}

// Snapshot 业务作用：观察文件 owner 的各类容量、真实关闭与失败事实。
// 参数说明: 无。
// 返回：独立值副本；Drained 表示责任已退出，成功还须检查各文件 Err/Failed，空 guard 无责任。
func (g *Guard) Snapshot() FileLogSnapshot {
	result := FileLogSnapshot{
		Stopped: true,
		Drained: true,
	}
	if g == nil || g.state == nil {
		return result
	}
	for i, writer := range g.state.writers {
		value := writer.snapshot()
		result.Stopped = result.Stopped && value.Stopped
		result.Drained = result.Drained && value.Drained
		if i == 0 {
			result.Info = value
		} else {
			result.ErrorFile = &value
		}
	}
	return result
}
