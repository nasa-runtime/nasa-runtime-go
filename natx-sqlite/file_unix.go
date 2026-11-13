//go:build linux || darwin

package natxsqlite

import (
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

type fileIdentity struct {
	device uint64
	inode  uint64
}

type ownedFiles struct {
	path           string
	parent         string
	name           string
	lockName       string
	directory      *os.File
	database       *os.File
	lock           *os.File
	parentIdentity fileIdentity
	identity       fileIdentity
	lockIdentity   fileIdentity
}

// acquireFiles 业务作用：以规范父目录和单个末级名称取得进程及OS独占，创建只发生在明确授权的首次入口。
// 参数说明：
// - options：固定本地私有文件声明。
// 返回：已复验主文件、锁及sidecar的实际文件责任；失败先实际关闭已取得材料，关闭未确认保留进程登记。
func acquireFiles(options FileOptions) (result *ownedFiles, reservation *fileReservation, created bool, err error) {
	path := options.Path
	if len(path) == 0 || len(path) > 4096 || !utf8.ValidString(path) || strings.TrimSpace(path) == "" || strings.ContainsFunc(path, unicode.IsControl) || strings.ContainsAny(path, "?#") || strings.Contains(path, "://") || strings.HasPrefix(path, "file:") || path == ":memory:" || strings.HasSuffix(path, "/") || options.ReadOnly && (options.CreateIfMissing || options.CreateParentDirectories) {
		return nil, nil, false, ErrFileInvalid
	}
	if leaf := filepath.Base(path); leaf == "." || leaf == ".." || leaf == "/" {
		return nil, nil, false, ErrFileInvalid
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, nil, false, ErrFileInvalid
	}
	name := filepath.Base(absolute)
	if name == "." || name == ".." || name == "/" || len(name) > 200 {
		return nil, nil, false, ErrFileInvalid
	}
	parent := filepath.Dir(absolute)
	if options.CreateParentDirectories {
		if err := os.MkdirAll(parent, 0700); err != nil {
			return nil, nil, false, ErrFileInvalid
		}
	}
	parent, err = filepath.EvalSymlinks(parent)
	if err != nil {
		return nil, nil, false, ErrFileInvalid
	}
	var parentStat unix.Stat_t
	if err := unix.Stat(parent, &parentStat); err != nil || !validParent(parentStat) {
		return nil, nil, false, ErrFileIdentity
	}
	absolute = filepath.Join(parent, name)
	reservation, err = reserveFile(absolute)
	if err != nil {
		return nil, nil, false, err
	}
	files := &ownedFiles{
		path:           absolute,
		parent:         parent,
		name:           name,
		lockName:       name + ".owner.lock",
		parentIdentity: identityOf(parentStat),
	}
	delivered := false
	defer func() {
		if !delivered {
			if closeErr := files.close(); closeErr != nil {
				err = closeErr
			} else {
				releaseFileReservation(absolute, reservation)
			}
		}
	}()
	// OS打开之前先固定未完整取得的责任；失败关闭未确认时，剩余句柄仍由原登记保活。
	if !anchorFileAuthority(absolute, reservation, files, nil) {
		return nil, reservation, false, ErrFileOwned
	}
	dirFD, err := unix.Open(parent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, reservation, false, ErrFileIdentity
	}
	files.directory = os.NewFile(uintptr(dirFD), parent)
	var heldParent unix.Stat_t
	if err := unix.Fstat(dirFD, &heldParent); err != nil || !validParent(heldParent) || identityOf(heldParent) != files.parentIdentity {
		return nil, reservation, false, ErrFileIdentity
	}
	lockFD, err := unix.Openat(dirFD, files.lockName, unix.O_RDWR|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
	if err != nil {
		return nil, reservation, false, ErrFileIdentity
	}
	files.lock = os.NewFile(uintptr(lockFD), files.lockName)
	var lockStat unix.Stat_t
	if err := unix.Fstat(lockFD, &lockStat); err != nil || !validPrivateFile(lockStat) {
		return nil, reservation, false, ErrFileIdentity
	}
	files.lockIdentity = identityOf(lockStat)
	// 稳定锁不改名或删除，后来的合规实例必须竞争同一inode，而不是另建一个看似同名的锁。
	if err := unix.Flock(lockFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, reservation, false, ErrFileOwned
	}
	flags := unix.O_RDONLY
	if !options.ReadOnly {
		flags = unix.O_RDWR
	}
	databaseFD, openErr := unix.Openat(dirFD, name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if openErr == unix.ENOENT && options.CreateIfMissing && !options.ReadOnly {
		// 遗留sidecar可能属于旧库未完成的持久状态，缺失主文件时不能新建空库并混入它们。
		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			var stat unix.Stat_t
			if err := unix.Fstatat(dirFD, name+suffix, &stat, unix.AT_SYMLINK_NOFOLLOW); err != unix.ENOENT {
				return nil, reservation, false, ErrFileIdentity
			}
		}
		databaseFD, openErr = unix.Openat(dirFD, name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
		created = openErr == nil
	}
	if openErr != nil {
		return nil, reservation, false, ErrFileIdentity
	}
	files.database = os.NewFile(uintptr(databaseFD), name)
	var stat unix.Stat_t
	if err := unix.Fstat(databaseFD, &stat); err != nil || !validPrivateFile(stat) {
		return nil, reservation, false, ErrFileIdentity
	}
	files.identity = identityOf(stat)
	if err := files.verify(); err != nil {
		return nil, reservation, false, err
	}
	delivered = true
	return files, reservation, created, nil
}

// identityOf 业务作用：把实际内核文件身份固定为设备和inode，不用可变路径文本替代同一对象证据。
// 参数说明：
// - stat：内核取得的原文件元数据。
// 返回：可比较的固定身份，不取得锁或文件访问权。
func identityOf(stat unix.Stat_t) fileIdentity {
	return fileIdentity{
		device: uint64(stat.Dev),
		inode:  uint64(stat.Ino),
	}
}

// validParent 业务作用：限定数据库父目录不受其它账号写入，防止非协议参与者替换主文件和稳定锁。
// 参数说明：
// - stat：当前父目录元数据。
// 返回：真实目录且group/other无写权限时true；不承诺网络文件系统或同账号越过协议的写入隔离。
func validParent(stat unix.Stat_t) bool {
	return stat.Mode&unix.S_IFMT == unix.S_IFDIR && stat.Mode&0022 == 0
}

// validPrivateFile 业务作用：拒绝符号链接、硬链接别名、其它账号材料及开放权限，统一主库、锁和sidecar边界。
// 参数说明：
// - stat：不跟随末级链接的实际元数据。
// 返回：当前账号的普通单链接文件且无group/other权限时true。
func validPrivateFile(stat unix.Stat_t) bool {
	return stat.Mode&unix.S_IFMT == unix.S_IFREG && stat.Nlink == 1 && stat.Uid == uint32(os.Geteuid()) && stat.Mode&0077 == 0
}

// verify 业务作用：复验原父目录、主文件和稳定锁身份，并验证当前sidecar，禁止重连取得替换库或公开材料。
// 参数说明: 无。
// 返回：全部证据仍成立时nil，任一类型、权限、身份或IO失败固定拒绝；调用方必须持真实文件引用。
func (f *ownedFiles) verify() error {
	var parent unix.Stat_t
	if err := unix.Stat(f.parent, &parent); err != nil || !validParent(parent) || identityOf(parent) != f.parentIdentity {
		return ErrFileIdentity
	}
	dirFD := int(f.directory.Fd())
	for _, expected := range []struct {
		name     string
		identity fileIdentity
	}{
		{
			name:     f.name,
			identity: f.identity,
		},
		{
			name:     f.lockName,
			identity: f.lockIdentity,
		},
	} {
		var stat unix.Stat_t
		if err := unix.Fstatat(dirFD, expected.name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil || !validPrivateFile(stat) || identityOf(stat) != expected.identity {
			return ErrFileIdentity
		}
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		name := f.name + suffix
		var stat unix.Stat_t
		err := unix.Fstatat(dirFD, name, &stat, unix.AT_SYMLINK_NOFOLLOW)
		if err == unix.ENOENT {
			continue
		}
		if err != nil {
			return ErrFileIdentity
		}
		if stat.Mode&unix.S_IFMT == unix.S_IFREG && stat.Nlink == 0 {
			// 原生关闭可能已删除第一次取得的sidecar，只复验一次当前路径，不把旧零链接快照当成当前材料。
			err = unix.Fstatat(dirFD, name, &stat, unix.AT_SYMLINK_NOFOLLOW)
			if err == unix.ENOENT {
				continue
			}
		}
		if err != nil || !validPrivateFile(stat) {
			return ErrFileIdentity
		}
	}
	return nil
}

// close 业务作用：在原真实访问全部退出后依序关闭验证主文件、目录和最后的稳定锁，失败时保持剩余权威。
// 参数说明: 无。
// 返回：全部Close实际成功才nil；任一未确认立即停止后续释放，不删除主文件、sidecar或稳定锁。
func (f *ownedFiles) close() error {
	for _, file := range []*os.File{f.database, f.directory, f.lock} {
		if file != nil {
			if err := file.Close(); err != nil {
				return ErrFileClose
			}
		}
	}
	return nil
}
