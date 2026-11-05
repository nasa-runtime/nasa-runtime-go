package nalog

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

var errArchiveIndex = errors.New("log archive index exhausted")

var errArchiveExists = errors.New("log archive path already exists")

// archive 记录受保留策略管理的归档身份和字节大小，活动文件不进入归档集合。
type archive struct {
	date  string
	index uint32
	path  string
	size  int64
}

// rollingFile 由一个异步写入循环独占，按本地日期与字节阈值归档；不提供多进程共享目录锁。
type rollingFile struct {
	dir            string
	base           string // 文件基名："info" / "error"
	date           string // 当前活动文件归属日期
	index          uint32 // 当前日期下一个归档序号（%i）
	written        int64  // 当前活动文件已写字节（用于按大小滚动）
	maxFileSize    int64
	maxHistoryDays int64
	totalSizeCap   int64
	file           *os.File
	firstWrite     bool
	rollPending    bool // 归档已经改名，活动路径重开之前不得继续向旧句柄追加。
	cleanOnStart   bool
	rollFault      EventGate
	cleanupFault   EventGate
}

// activePath 业务作用：定位固定类别的活动日志，保持消费者读取路径稳定。
// 参数说明：
// - dir：日志目录。
// - base：info 或 error 文件类别。
// 返回：该类别的活动文件路径，不访问磁盘。
func activePath(dir, base string) string {
	return filepath.Join(dir, base+".log")
}

// archivePath 业务作用：为一次滚动构造按日期和序号区分的归档路径。
// 参数说明：
// - dir：日志目录。
// - base：日志类别。
// - date：原活动文件所属本地日期。
// - index：该日期内的归档序号。
// 返回：与活动文件分离的归档路径，不创建文件。
func archivePath(dir, base, date string, index uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%s_%s.%d.log", base, date, index))
}

// today 业务作用：按宿主本地时区确定日志滚动日期。
// 参数说明: 无。
// 返回：YYYY-MM-DD 日期；跨日由写入路径观察，不额外创建定时任务。
func today() string {
	return time.Now().Format("2006-01-02")
}

// openRollingFile 业务作用：验证候选日志目录与活动文件可写，不提前滚动或清理既有输出。
// 参数说明：
// - cfg：候选目录、容量和保留策略，调用方在发布前保持其值稳定。
// - base：info 或 error 文件类别。
// 返回：已打开但尚未激活的 writer；失败不改变现有日志选择，成功后必须 Close。
func openRollingFile(cfg *FileLogConfig, base string) (*rollingFile, error) {
	dir := cfg.Dir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	active := activePath(dir, base)
	// 候选尚未发布时旧 writer 仍可写入；只以 append 打开，不能据此移动或删除它的文件。
	f, err := os.OpenFile(active, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &rollingFile{
		dir:            dir,
		base:           base,
		date:           today(),
		maxFileSize:    cfg.MaxFileSize,
		maxHistoryDays: cfg.MaxHistoryDays,
		totalSizeCap:   cfg.TotalSizeCap,
		file:           f,
		firstWrite:     true,
		cleanOnStart:   cfg.CleanHistoryOnStart,
	}, nil
}

// nextIndex 业务作用：扫描同一类别和日期的既有序号，避免正常重启复用已有归档名。
// 参数说明：
// - dir：归档目录。
// - base：日志类别。
// - date：本次归档所属日期。
// 返回：最大 uint32 序号加一，无匹配项为零；目录不可读或序号耗尽返回错误，不回绕复用旧归档。
func nextIndex(dir, base, date string) (uint32, error) {
	prefix := fmt.Sprintf("%s_%s.", base, date)
	var maxIdx int64 = -1
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	for _, ent := range entries {
		name := ent.Name()
		rest, ok := strings.CutPrefix(name, prefix)
		if !ok {
			continue
		}
		num, ok := strings.CutSuffix(rest, ".log")
		if !ok {
			continue
		}
		if i, err := strconv.ParseUint(num, 10, 32); err == nil {
			if int64(i) > maxIdx {
				maxIdx = int64(i)
			}
		}
	}
	if maxIdx < 0 {
		return 0, nil
	}
	if maxIdx == math.MaxUint32 {
		return 0, errArchiveIndex
	}
	return uint32(maxIdx) + 1, nil
}

// activate 业务作用：首次实际写入时重新取得活动文件及归档状态，避免候选持有已轮转的旧 inode。
// 参数说明: 无。
// 返回：重新打开并取得元数据后激活；失败保留未激活状态和关闭责任，禁止向可能已被归档的候选句柄追加。
func (rf *rollingFile) activate() error {
	f, err := os.OpenFile(activePath(rf.dir, rf.base), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	date := info.ModTime().In(time.Local).Format("2006-01-02")
	index, err := nextIndex(rf.dir, rf.base, date)
	if err != nil {
		_ = f.Close()
		return err
	}
	// 确认新句柄可用后才释放候选句柄；准备之后发生的旧 writer 滚动不改变新活动文件选择。
	if err := rf.file.Close(); err != nil {
		_ = Diagnostic(LevelError, "nalog", "candidate_close", logFailureReason(err), slog.String("source", rf.base))
	}
	rf.file = f
	rf.written = info.Size()
	rf.date = date
	rf.index = index
	rf.firstWrite = false
	if rf.cleanOnStart {
		rf.cleanup()
	}
	return nil
}

// maybeRoll 业务作用：在实际写入前按日期或单文件字节阈值切换活动文件。
// 参数说明：
// - incoming：本次完整写入的字节数。
// 返回：无需切换或成功切换时为 nil；改名前失败可继续使用活动句柄，改名后失败必须等活动路径重新打开。
func (rf *rollingFile) maybeRoll(incoming int) error {
	if rf.firstWrite {
		if err := rf.activate(); err != nil {
			return err
		}
	}
	if rf.rollPending {
		return rf.finishRoll()
	}
	now := today()
	dayChanged := now != rf.date
	// 空文件接纳完整首条，即使单条超限也不拆分；差值比较避免计数相加溢出后漏滚。
	sizeExceeded := rf.written > 0 && (rf.written > rf.maxFileSize || int64(incoming) > rf.maxFileSize-rf.written)
	if !dayChanged && !sizeExceeded {
		return nil
	}
	if err := rf.archiveActive(); err != nil {
		return err
	}
	return rf.finishRoll()
}

// archiveActive 业务作用：同步并归档当前活动文件，成功后立即撤销旧句柄的追加资格。
// 参数说明: 无。
// 返回：改名成功后保留待重开责任；此前任何失败均保留原活动路径，不宣称归档已经完成。
func (rf *rollingFile) archiveActive() error {
	index, err := nextIndex(rf.dir, rf.base, rf.date)
	if err != nil {
		return err
	}
	rf.index = index
	// 当前活动文件归属 rf.date / rf.index → 归档。
	active := activePath(rf.dir, rf.base)
	archived := archivePath(rf.dir, rf.base, rf.date, rf.index)
	// 单 owner 也不能覆盖扫描后出现的目录或文件；跨进程竞争不由此检查提供互斥。
	if _, err := os.Lstat(archived); err == nil {
		return errArchiveExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// 同步失败时不宣称归档完成，保留原活动句柄供本次追加及后续观察。
	if err := rf.file.Sync(); err != nil {
		return err
	}
	// 归档失败保留原句柄供本次追加，不能因为滚动失败先关闭仍能承接日志的文件。
	if err := os.Rename(active, archived); err != nil {
		return err
	}
	// 改名已使旧 fd 指向归档；即使新活动路径不可用，也不能再把后续记录混入归档。
	rf.rollPending = true
	return nil
}

// finishRoll 业务作用：在归档改名之后重新取得活动路径，解除暂停写入并完成滚动。
// 参数说明: 无。
// 返回：打开及元数据成功后替换句柄并清理归档；失败保持待重开状态供下一次实际写入重试。
func (rf *rollingFile) finishRoll() error {
	f, err := os.OpenFile(activePath(rf.dir, rf.base), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if err := rf.file.Close(); err != nil {
		_ = Diagnostic(LevelError, "nalog", "retired_file_close", logFailureReason(err), slog.String("source", rf.base))
	}
	rf.file = f
	rf.date = info.ModTime().In(time.Local).Format("2006-01-02")
	rf.index = 0
	rf.written = info.Size()
	// 活动句柄和计数先完整发布，再观察完成；清理不会删除仍等待重开的归档句柄。
	rf.rollPending = false
	_ = Diagnostic(LevelInfo, "nalog", "file_roll", "completed", slog.String("source", rf.base))
	rf.cleanup()
	return nil
}

// cleanup 业务作用：只对当前类别的规则归档应用天数与总字节保留策略。
// 参数说明: 无。
// 返回：尽力删除超期或最旧归档，不处理活动文件、目录、符号链接及不匹配命名的文件；I/O 失败不能证明容量已达标。
func (rf *rollingFile) cleanup() {
	var failure error
	failed, removed := 0, 0
	defer func() {
		reportLogCondition(&rf.cleanupFault, "archive_cleanup", rf.base, LevelWarn, failure)
		if removed > 0 {
			_ = Diagnostic(LevelInfo, "nalog", "archive_cleanup", "files_removed",
				slog.String("source", rf.base),
				slog.Int("removed", removed),
				slog.Int("failed", failed),
			)
		}
	}()
	prefix := rf.base + "_"
	var archives []archive
	entries, err := os.ReadDir(rf.dir)
	if err != nil {
		failure = err
		return
	}
	for _, ent := range entries {
		// 日志保留不取得目录或外链的删除权，名称相似也不能扩大清理范围。
		if !ent.Type().IsRegular() {
			continue
		}
		name := ent.Name()
		rest, ok := strings.CutPrefix(name, prefix)
		if !ok {
			continue
		}
		rest, ok = strings.CutSuffix(rest, ".log")
		if !ok {
			continue
		}
		// rest = "YYYY-MM-DD.i"（日期内无 '.'，最后一个 '.' 之后是序号）。
		// 用 LastIndex 切分，避免日期里出现意外字符时误判。
		dot := strings.LastIndex(rest, ".")
		if dot < 0 {
			continue
		}
		date := rest[:dot]
		idxStr := rest[dot+1:]
		idx, err := strconv.ParseUint(idxStr, 10, 32)
		if err != nil {
			continue
		}
		if !isArchiveDate(date) {
			continue
		}
		info, err := ent.Info()
		if err != nil {
			failed++
			if failure == nil {
				failure = err
			}
			continue
		}
		archives = append(archives, archive{
			date:  date,
			index: uint32(idx),
			path:  filepath.Join(rf.dir, name),
			size:  info.Size(),
		})
	}

	// 1) maxHistory：删除早于 cutoff 的（YYYY-MM-DD 字典序即时间序）。
	if cutoff := archiveHistoryCutoff(time.Now(), rf.maxHistoryDays); cutoff != "" {
		kept := archives[:0]
		for _, a := range archives {
			if a.date < cutoff {
				if err := os.Remove(a.path); err != nil {
					kept = append(kept, a)
					failed++
					if failure == nil {
						failure = err
					}
				} else {
					removed++
				}
			} else {
				kept = append(kept, a)
			}
		}
		archives = kept
	}

	// 2) totalSizeCap：总量超限则最旧优先删除。
	if rf.totalSizeCap > 0 {
		deleted, denied, err := trimArchiveBytes(archives, rf.totalSizeCap)
		removed += deleted
		failed += denied
		if failure == nil {
			failure = err
		}
	}
}

// archiveHistoryCutoff 业务作用：按本地日历计算最早保留日期，避免巨大天数截断或日期运算回绕后误删归档。
// 参数说明：
// - now：观察到的当前本地时间。
// - days：非负保留天数；负值表示不执行年龄清理。
// 返回：四位年份范围内的日期边界；早于归档命名下界或禁用时返回空值，不影响独立字节预算。
func archiveHistoryCutoff(now time.Time, days int64) string {
	if days < 0 {
		return ""
	}
	// 将本地年月日映射为 UTC 日编号，仅做日历运算，避免夏令时和 time.Duration 的范围约束。
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).Unix() / 86400
	minimum := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC).Unix() / 86400
	if days > day-minimum {
		// 归档只接受四位非负年份；边界早于这个范围时，没有可按年龄删除的文件。
		return ""
	}
	return time.Unix((day-days)*86400, 0).UTC().Format("2006-01-02")
}

// trimArchiveBytes 业务作用：按最旧优先删除已确认归档，直到剩余字节符合容量策略或删除失败。
// 参数说明：
// - archives：仅包含允许清理的普通归档及非负文件大小，调用方独占此切片。
// - limit：正的归档总字节上限，不包括活动文件。
// 返回：实际删除数、删除失败数及首个错误；删除失败的文件持续计入剩余总量。
func trimArchiveBytes(archives []archive, limit int64) (removed, failed int, failure error) {
	sort.Slice(archives, func(i, j int) bool {
		if archives[i].date != archives[j].date {
			return archives[i].date < archives[j].date
		}
		return archives[i].index < archives[j].index
	})
	// 条目数量受 int 限制、单文件大小受 int64 限制；双字计数精确保留总和，不能用饱和值减法提前放行。
	var low, high uint64
	for _, item := range archives {
		var carry uint64
		low, carry = bits.Add64(low, uint64(item.size), 0)
		high += carry
	}
	for _, item := range archives {
		if high == 0 && low <= uint64(limit) {
			break
		}
		if err := os.Remove(item.path); err != nil {
			failed++
			if failure == nil {
				failure = err
			}
			continue
		}
		var borrow uint64
		low, borrow = bits.Sub64(low, uint64(item.size), 0)
		high -= borrow
		removed++
	}
	return removed, failed, failure
}

// isArchiveDate 业务作用：限制保留清理只接受 YYYY-MM-DD 数字格式的归档日期段。
// 参数说明：
// - date：文件名中的原始日期段，不进行归一化。
// 返回：十字节且年月日均为 ASCII 数字、分隔符位置正确时为 true；不验证日历有效性。
func isArchiveDate(date string) bool {
	if len(date) != 10 || date[4] != '-' || date[7] != '-' {
		return false
	}
	for i := range len(date) {
		if i != 4 && i != 7 && (date[i] < '0' || date[i] > '9') {
			return false
		}
	}
	return true
}

// Write 业务作用：按需激活及滚动后追加完整日志字节，禁止向已归档或尚未复验的句柄追加。
// 参数说明：
// - buf：本次写入正文，调用期间由写入者独占。
// 返回：底层实际字节数及错误；改名前滚动失败仍尝试活动文件，首次激活或改名后重开失败返回零和错误。
func (rf *rollingFile) Write(buf []byte) (int, error) {
	err := rf.maybeRoll(len(buf))
	blocked := rf.firstWrite || rf.rollPending
	reportLogCondition(&rf.rollFault, "file_roll", rf.base, LevelWarn, err)
	if err != nil && blocked {
		// 无可靠活动路径时宁可明确计为写入失败，也不能污染已经冻结的归档内容。
		return 0, err
	}
	n, err := rf.file.Write(buf)
	if int64(n) > math.MaxInt64-rf.written {
		rf.written = math.MaxInt64
	} else {
		rf.written += int64(n)
	}
	return n, err
}

// Flush 业务作用：请求将当前文件已写内容同步到存储。
// 参数说明: 无。
// 返回：底层 Sync 结果，不代表尚在外层队列中的记录已写入。
func (rf *rollingFile) Flush() error {
	return rf.file.Sync()
}

// Close 业务作用：在唯一写入循环停止后同步并关闭文件句柄。
// 参数说明: 无。
// 返回：合并 Sync 与 Close 错误；同步失败仍尝试关闭句柄，调用方必须先停止所有写入。
func (rf *rollingFile) Close() error {
	return errors.Join(rf.file.Sync(), rf.file.Close())
}
