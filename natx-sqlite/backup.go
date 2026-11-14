package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"nasa/nalog"
)

type PublicationOutcome uint8

const (
	PublicationNotAttempted PublicationOutcome = iota
	PublicationUnknown
	PublicationLinked
	PublicationDurable
)

type BackupErrorOrigin uint8

const (
	BackupOriginUnknown BackupErrorOrigin = iota
	BackupOriginSource
	BackupOriginTarget
	BackupOriginPublication
)

var ErrBackupTarget = errors.New("natx-sqlite: backup target rejected")
var ErrBackupCopy = errors.New("natx-sqlite: backup copy unconfirmed")
var ErrBackupClose = errors.New("natx-sqlite: backup target close unconfirmed")
var ErrBackupPublication = errors.New("natx-sqlite: backup publication unconfirmed")
var ErrBackupCleanup = errors.New("natx-sqlite: backup temporary cleanup unconfirmed")

type BackupReport struct {
	Path        string
	Pages       uint32
	Bytes       uint64
	JournalMode JournalMode
}

type BackupError struct {
	Origin       BackupErrorOrigin
	Publication  PublicationOutcome
	TargetClosed bool
	Retained     bool
	NativeCode   int32
	cause        error
}

type publicationState struct {
	destination  string
	temporary    string
	finalName    string
	tempName     string
	files        *ownedFiles
	reservation  *fileReservation
	file         *FileOwner
	root         *fileReference
	target       *ConnectionOwner
	identityDev  uint64
	identityIno  uint64
	outcome      PublicationOutcome
	retained     bool
	finished     bool
	targetClosed bool
}

type backupRequest struct {
	destination string
	mode        JournalMode
	standalone  bool
	report      BackupReport
	publication *publicationState
	origin      BackupErrorOrigin
}

var backupFault nalog.EventGate

type backupContext struct {
	budget statementBudget
}

// Deadline 业务作用：目标准备沿用已冻结的原维护截止点，不再次调用宿主Deadline或续期。
// 参数说明: 无。
// 返回：原维护截止点，总是存在。
func (c backupContext) Deadline() (time.Time, bool) {
	return c.budget.deadline, true
}

// Done 业务作用：目标准备观察原请求取消，不为文件IO创建假超时后台工作。
// 参数说明: 无。
// 返回：原已捕获取消通道，nil表示没有请求取消通知。
func (c backupContext) Done() <-chan struct{} {
	return c.budget.done
}

// Err 业务作用：目标准备边界复验原来源资格，目标连接不能脱离来源继续发布。
// 参数说明: 无。
// 返回：原预算或停止固定错误；有效时nil。
func (c backupContext) Err() error {
	return c.budget.check()
}

// Value 业务作用：私有目标准备不继承业务SQL作用域或宿主任意值回调。
// 参数说明：
// - key：目标准备查询的context键，不授予额外权限。
// 返回：nil；原作用域已由维护入口裁决。
func (c backupContext) Value(key any) any {
	return nil
}

// observeBackup 业务作用：记录备份的固定阶段事实，不展开目标路径、源内容或原始错误。
// 参数说明：
// - source：原来源，可为nil以表达无效入口。
// - cause：本包固定失败或取消，不调用宿主错误方法。
// - request：本次候选及不可撤销的发布事实。
// - effects：原生开始和完成证据。
// 返回：持久成功INFO，取消DEBUG，可控拒绝WARN，其余失败ERROR；固定门禁且无控制锁IO。
func observeBackup(source *dataSourceState, cause error, request *backupRequest, effects *checkpointState) {
	id := uint64(0)
	if source != nil {
		id = source.identity.OwnerID
	}
	if cause == nil && request.report.Path != "" {
		fileLogger.Info("SQLite backup durably published", "operation", "backup_completed", "source_id", id, "pages", request.report.Pages, "bytes", request.report.Bytes)
		if decision := backupFault.Recovery(); decision.Emit {
			fileLogger.Info("SQLite subsequent backup recovered", "operation", "backup_recovered", "source_id", id, "suppressed", decision.Suppressed)
		}
		return
	}
	level := slog.LevelError
	if cause == context.Canceled {
		level = slog.LevelDebug
	} else if cause == context.DeadlineExceeded || cause == ErrBackupTarget || cause == ErrFileOwned || cause == ErrBorrowScope || cause == ErrBorrowClosed || cause == ErrDataSourceAcquire || cause == ErrDataSourceCapacity || cause == ErrDataSourceClosed {
		level = slog.LevelWarn
	}
	publication := PublicationNotAttempted
	if request.publication != nil {
		publication = request.publication.outcome
	}
	if decision := backupFault.Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite backup rejected", "operation", "backup_rejected", "source_id", id, "origin", request.origin, "publication", publication, "native_started", effects.started.Load(), "native_completed", effects.completed.Load(), "suppressed", decision.Suppressed)
	}
}

type backupBackend interface {
	// backup 业务作用：复制原连接到独立候选，真实校验、关闭及持久发布前不交付备份。
	// 参数说明：
	// - request：固定目标、原候选责任与完成报告，不授予业务原生句柄。
	// - budget：原维护总预算、来源停止与原连接身份。
	// - effects：真实复制开始、完成与引擎状态证据。
	// 返回：完整持久发布才nil；失败保留发布事实，不将无归属证据的IO错误归因源库。
	backup(request *backupRequest, budget statementBudget, effects *checkpointState) error
}

// BackupTo 业务作用：由来源owner把当前SQLite内容复制为独立DELETE备份，目标必须不存在，最终发布不可覆盖。
// 参数说明：
// - ctx：维护门、取池、复制、校验、实际关闭、发布与日志共用的独立总预算。
// - destination：已存在私有目录内的新普通文件路径，不接受URI、内存库或保留临时命名空间。
// 返回：数据及目录持久确认、最终资格成立才交付报告；BackupError保留发布和真实关闭事实，失败不删除最终目标。
func (o *DataSourceOwner) BackupTo(ctx context.Context, destination string) (*BackupReport, error) {
	request := &backupRequest{
		destination: destination,
		mode:        JournalDelete,
	}
	_, err := o.maintain(ctx, CheckpointPassive, nil, request, nil, nil)
	if failure, exists := err.(*CheckpointError); exists {
		publication, closed, retained := PublicationNotAttempted, false, false
		if p := request.publication; p != nil {
			publication, closed, retained = p.outcome, p.targetClosed, p.retained
		}
		return nil, &BackupError{
			Origin:       request.origin,
			Publication:  publication,
			TargetClosed: closed,
			Retained:     retained,
			NativeCode:   failure.NativeCode,
			cause:        failure.cause,
		}
	}
	if err != nil {
		return nil, err
	}
	return &request.report, nil
}

// String 业务作用：默认展示备份报告时不自动展开目标路径，业务须显式读取Path再自行处理。
// 参数说明: 无。
// 返回：固定类型摘要，不替代持久发布结果。
func (r BackupReport) String() string {
	return "natxsqlite.BackupReport"
}

// GoString 业务作用：详细格式化同样保持备份目标材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (r BackupReport) GoString() string {
	return r.String()
}

// LogValue 业务作用：日志不自动展开备份路径。
// 参数说明: 无。
// 返回：固定摘要。
func (r BackupReport) LogValue() slog.Value {
	return slog.StringValue(r.String())
}

// Error 业务作用：备份失败默认展示不包含目标、源文件或原始引擎材料。
// 参数说明: 无。
// 返回：固定摘要，归属、发布和真实关闭事实由显式字段表达。
func (e *BackupError) Error() string {
	return "natx-sqlite: backup failed"
}

// GoString 业务作用：详细格式化不展开备份原因或路径。
// 参数说明: 无。
// 返回：固定摘要。
func (e *BackupError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：结构化日志不自动遍历备份原原因。
// 参数说明: 无。
// 返回：固定摘要。
func (e *BackupError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：允许业务显式识别固定备份失败或取消，不按错误文本决定发布结果。
// 参数说明: 无。
// 返回：原固定原因；nil接收者为nil。
func (e *BackupError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}
