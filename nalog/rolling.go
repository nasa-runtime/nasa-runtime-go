package nalog

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ────────────────────────────────────────────────────────────────────────────
// 按天 + 按大小滚动文件（logback SizeAndTimeBasedRollingPolicy 风格）
// ────────────────────────────────────────────────────────────────────────────
// 活动文件固定 {dir}/{base}.log；跨天或 written+incoming > maxFileSize 时，把它改名为
// 归档 {dir}/{base}_{YYYY-MM-DD}.{i}.log，再开新的活动文件。每次归档后跑保留清理。
// 逐条对照 Rust RollingFile。
//
// 与 Rust 不同：Rust 由 tracing-appender 的单一后台线程独占写入，故 RollingFile 内部无锁。
// Go 这里同样保证由 asyncWriter 的单一 goroutine 独占调用 Write，故也无需加锁。
// 不使用 lumberjack——其归档命名（按天 + .%i 当日序号 + maxHistory 按天 + totalSizeCap 按总量）
// 与本实现不一致，必须自己移植。

// archive 一个归档文件的元信息：(日期 YYYY-MM-DD, 当日序号 i, 路径, 字节大小)。对照 Rust 的 type Archive。
type archive struct {
	date  string
	index uint32
	path  string
	size  int64
}

// rollingFile 是滚动文件写入器（对照 Rust struct RollingFile）。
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
}

// activePath 活动文件路径 {dir}/{base}.log。对照 Rust active_path。
func activePath(dir, base string) string {
	return filepath.Join(dir, base+".log")
}

// archivePath 归档文件路径 {dir}/{base}_{date}.{index}.log。对照 Rust archive_path。
func archivePath(dir, base, date string, index uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%s_%s.%d.log", base, date, index))
}

// today 当前本地日期 YYYY-MM-DD（与日志时间戳同用 Local 时区）。对照 Rust today。
func today() string {
	return time.Now().Format("2006-01-02")
}

// openRollingFile 打开/续写滚动文件。对照 Rust RollingFile::open。
//
// 重启跨天处理：活动文件存在且 mtime 非今天 → 先归档昨天尾巴（避免昨天内容混进今天）；
// 同天则 append 续写不覆盖。clean_history_on_start 时 open 后立即跑一次 cleanup。
func openRollingFile(cfg *FileLogConfig, base string) (*rollingFile, error) {
	dir := cfg.Dir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	active := activePath(dir, base)
	todayStr := today()

	// 重启跨天：活动文件存在且最后修改日期非今天 → 先归档（避免昨天尾巴混进今天）。
	if info, err := os.Stat(active); err == nil {
		fdate := info.ModTime().Format("2006-01-02")
		if fdate != todayStr {
			idx := nextIndex(dir, base, fdate)
			// 忽略 rename 错误（与 Rust 的 `let _ = rename(...)` 一致）：
			// 即使归档失败也继续以 append 打开，不阻塞启动。
			_ = os.Rename(active, archivePath(dir, base, fdate, idx))
		}
	}

	// append 打开：同一天内进程重启续写同一活动文件，不覆盖。
	f, err := os.OpenFile(active, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	var written int64
	if info, err := f.Stat(); err == nil {
		written = info.Size()
	}
	rf := &rollingFile{
		dir:            dir,
		base:           base,
		date:           todayStr,
		index:          nextIndex(dir, base, todayStr),
		written:        written,
		maxFileSize:    cfg.MaxFileSize,
		maxHistoryDays: cfg.MaxHistoryDays,
		totalSizeCap:   cfg.TotalSizeCap,
		file:           f,
	}
	if cfg.CleanHistoryOnStart {
		rf.cleanup()
	}
	return rf, nil
}

// nextIndex 扫描既有 {base}_{date}.{i}.log，返回该日期下一个可用序号（max+1，无则 0）。
// 对照 Rust next_index。
func nextIndex(dir, base, date string) uint32 {
	prefix := fmt.Sprintf("%s_%s.", base, date)
	var maxIdx int64 = -1
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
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
		return 0
	}
	return uint32(maxIdx) + 1
}

// maybeRoll 需要时滚动：跨天 → 归档旧日期并重置序号；同日 written+incoming 超限 → 归档当前序号并 +1。
// 对照 Rust maybe_roll。
func (rf *rollingFile) maybeRoll(incoming int) error {
	now := today()
	dayChanged := now != rf.date
	// 注意：written>0 的判断对齐 Rust——空文件写第一条即便超 maxFileSize 也不先滚（否则死循环）。
	sizeExceeded := rf.written > 0 && rf.written+int64(incoming) > rf.maxFileSize
	if !dayChanged && !sizeExceeded {
		return nil
	}
	// 当前活动文件归属 rf.date / rf.index → 归档。
	active := activePath(rf.dir, rf.base)
	archived := archivePath(rf.dir, rf.base, rf.date, rf.index)
	_ = rf.file.Sync()
	// 先 rename 再 close（Unix/Linux 允许重命名仍打开的文件，部署目标即此）：归档失败时**保持原 fd
	// 继续写同一活动文件、不做 close/reopen**——避免持续 rename 失败时每条日志都 churn 一次
	// Sync/Close/Open（旧实现的反复开关）。对齐 Rust「复用 self.file、rename 失败上抛、不反复开关」。
	if err := os.Rename(active, archived); err != nil {
		return err // 原 fd 仍打开在 active 上，照常追加写，不丢日志、不 churn
	}
	// 先打开新的活动文件，成功后再关闭旧的文件描述符（即使新开失败也保留旧 fd 指向归档，防止后续写直接抛 closed 错误）
	f, err := os.OpenFile(active, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	_ = rf.file.Close()
	rf.file = f
	if dayChanged {
		rf.date = now
		rf.index = 0
	} else {
		rf.index++
	}
	rf.written = 0
	rf.cleanup()
	return nil
}

// cleanup 保留清理（对照 logback maxHistory + totalSizeCap / Rust cleanup）：
//  1. 删除日期早于 (今天 - maxHistoryDays) 的归档（YYYY-MM-DD 字典序即时间序）；
//  2. 剩余归档若总量超 totalSizeCap，按"最旧优先"（date,index 升序）删除直至不超。
//
// 活动文件 {base}.log 不匹配 {base}_ 前缀，天然不被清理。
func (rf *rollingFile) cleanup() {
	prefix := rf.base + "_"
	var archives []archive
	entries, err := os.ReadDir(rf.dir)
	if err != nil {
		return
	}
	for _, ent := range entries {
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
		if len(date) != 10 {
			continue // 非 YYYY-MM-DD，跳过（不误删非归档文件）
		}
		var size int64
		if info, err := ent.Info(); err == nil {
			size = info.Size()
		}
		archives = append(archives, archive{date: date, index: uint32(idx), path: filepath.Join(rf.dir, name), size: size})
	}

	// 1) maxHistory：删除早于 cutoff 的（YYYY-MM-DD 字典序即时间序）。
	if rf.maxHistoryDays >= 0 {
		cutoff := time.Now().AddDate(0, 0, -int(rf.maxHistoryDays)).Format("2006-01-02")
		kept := archives[:0]
		for _, a := range archives {
			if a.date < cutoff {
				_ = os.Remove(a.path)
			} else {
				kept = append(kept, a)
			}
		}
		archives = kept
	}

	// 2) totalSizeCap：总量超限则最旧优先删除。
	if rf.totalSizeCap > 0 {
		sort.Slice(archives, func(i, j int) bool {
			if archives[i].date != archives[j].date {
				return archives[i].date < archives[j].date
			}
			return archives[i].index < archives[j].index
		})
		var total int64
		for _, a := range archives {
			total += a.size
		}
		for _, a := range archives {
			if total <= rf.totalSizeCap {
				break
			}
			if os.Remove(a.path) == nil {
				total -= a.size
			}
		}
	}
}

// Write 实现 io.Writer。先按需滚动，再写当前活动文件。
// 对照 Rust impl Write for RollingFile：滚动失败不影响写入（记一行 stderr，继续写当前文件）。
func (rf *rollingFile) Write(buf []byte) (int, error) {
	if err := rf.maybeRoll(len(buf)); err != nil {
		fmt.Fprintf(os.Stderr, "[log] roll failed: %v\n", err)
	}
	n, err := rf.file.Write(buf)
	rf.written += int64(n)
	return n, err
}

// Flush 刷盘。对照 Rust flush。
func (rf *rollingFile) Flush() error {
	return rf.file.Sync()
}

// Close 关闭底层文件（asyncWriter 退出时调用）。
func (rf *rollingFile) Close() error {
	_ = rf.file.Sync()
	return rf.file.Close()
}
