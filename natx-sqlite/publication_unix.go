//go:build linux || darwin

package natxsqlite

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// reservePublication 业务作用：在最终目标稳定锁下创建独立私有候选，半成品不使用最终目标名字。
// 参数说明：
// - destination：必须不存在且父目录已经存在的普通目标路径，不接受URI或保留临时命名空间。
// 返回：持有最终路径权威及临时文件真实引用的候选；部分取得或关闭未确认也保留原进程锚点。
func reservePublication(destination string) (publication *publicationState, err error) {
	if (FileOptions{Path: destination}).Validate() != nil {
		return nil, ErrBackupTarget
	}
	absolute, err := filepath.Abs(destination)
	if err != nil {
		return nil, ErrBackupTarget
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return nil, ErrBackupTarget
	}
	var parentStat unix.Stat_t
	if unix.Stat(parent, &parentStat) != nil || !validParent(parentStat) {
		return nil, ErrBackupTarget
	}
	name := filepath.Base(absolute)
	absolute = filepath.Join(parent, name)
	reservation, err := reserveFile(absolute)
	if err != nil {
		return nil, err
	}
	files := &ownedFiles{
		path:           absolute,
		parent:         parent,
		name:           name,
		lockName:       name + ".owner.lock",
		parentIdentity: identityOf(parentStat),
	}
	publication = &publicationState{
		destination: absolute,
		finalName:   name,
		files:       files,
		reservation: reservation,
	}
	if !anchorFileAuthority(absolute, reservation, files, nil) {
		return publication, ErrFileOwned
	}
	fd, err := unix.Open(parent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return publication, ErrBackupTarget
	}
	files.directory = os.NewFile(uintptr(fd), parent)
	var held unix.Stat_t
	if unix.Fstat(fd, &held) != nil || identityOf(held) != files.parentIdentity || !validParent(held) {
		return publication, ErrBackupTarget
	}
	lock, err := unix.Openat(fd, files.lockName, unix.O_RDWR|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
	if err != nil {
		return publication, ErrBackupTarget
	}
	files.lock = os.NewFile(uintptr(lock), files.lockName)
	if unix.Fstat(lock, &held) != nil || !validPrivateFile(held) {
		return publication, ErrBackupTarget
	}
	files.lockIdentity = identityOf(held)
	// 最终目标在复制前取得稳定锁，发布与目录同步结束之前不能让其它合规实例接管目标名字。
	if unix.Flock(lock, unix.LOCK_EX|unix.LOCK_NB) != nil {
		return publication, ErrFileOwned
	}
	if err := publication.requireAbsent(); err != nil {
		return publication, err
	}
	for range 16 {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return publication, ErrBackupTarget
		}
		candidate := ".nasa-sqlite-" + hex.EncodeToString(nonce[:]) + ".db"
		available, err := publication.temporaryAvailable(candidate)
		if err != nil {
			return publication, err
		}
		if !available {
			continue
		}
		main, err := unix.Openat(fd, candidate, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
		if err == unix.EEXIST {
			continue
		}
		if err != nil {
			return publication, ErrBackupTarget
		}
		files.database = os.NewFile(uintptr(main), candidate)
		publication.tempName = candidate
		publication.temporary = filepath.Join(parent, candidate)
		if unix.Fstat(main, &held) != nil || !validPrivateFile(held) {
			return publication, ErrBackupTarget
		}
		files.identity = identityOf(held)
		publication.identityDev, publication.identityIno = files.identity.device, files.identity.inode
		files.name, files.path = candidate, publication.temporary
		state := &fileState{
			path:            files.path,
			reservationPath: absolute,
			id:              reservation.id,
			reservation:     reservation,
			files:           files,
			created:         true,
			nativeInit:      make(chan struct{}, 1),
			nativeOwners:    make(map[uint64]*connectionState),
			nativeLimit:     1,
			publication:     publication,
			logger:          fileLogger,
			done:            make(chan struct{}),
		}
		publication.file = &FileOwner{state: state}
		publication.root, err = state.retain()
		if err != nil || !anchorFileAuthority(absolute, reservation, files, state) {
			return publication, ErrBackupTarget
		}
		return publication, nil
	}
	return publication, ErrBackupTarget
}

// requireAbsent 业务作用：禁止覆盖已存在目标或将孤立日志误接到新副本，检查不跟随末级符号链接。
// 参数说明: 无。
// 返回：最终主文件及全部sidecar缺失才nil；不删除任何已有材料。
func (p *publicationState) requireAbsent() error {
	fd := int(p.files.directory.Fd())
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		var stat unix.Stat_t
		if unix.Fstatat(fd, p.finalName+suffix, &stat, unix.AT_SYMLINK_NOFOLLOW) != unix.ENOENT {
			return ErrBackupTarget
		}
	}
	return nil
}

// temporaryAvailable 业务作用：排除候选与最终目标在文件系统上的等价名，以及已占用主文件、sidecar或其稳定锁。
// 参数说明：
// - name：保留命名空间内的新候选末级名。
// 返回：全部名字真正缺失才true；IO失证固定拒绝，不覆盖已有路径。
func (p *publicationState) temporaryAvailable(name string) (bool, error) {
	fd := int(p.files.directory.Fd())
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		for _, lock := range []string{"", ".owner.lock"} {
			var stat unix.Stat_t
			err := unix.Fstatat(fd, name+suffix+lock, &stat, unix.AT_SYMLINK_NOFOLLOW)
			if err == nil {
				return false, nil
			}
			if err != unix.ENOENT {
				return false, ErrBackupTarget
			}
		}
	}
	return true, nil
}

// publish 业务作用：候选原生已关闭后先同步文件，再不可覆盖发布并同步目录，失败不撤销已存在最终目标。
// 参数说明：
// - check：框架固定的源身份与原预算复验，不能授予新的业务资格。
// 返回：只有数据与目录均持久确认才Durable；发布后失败保留Linked/Unknown供宿主协调，绝不删除最终目标。
func (p *publicationState) publish(check func() error) error {
	if err := check(); err != nil {
		return err
	}
	if err := p.file.Check(); err != nil {
		return ErrBackupTarget
	}
	fd := int(p.files.directory.Fd())
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		var stat unix.Stat_t
		if unix.Fstatat(fd, p.tempName+suffix, &stat, unix.AT_SYMLINK_NOFOLLOW) != unix.ENOENT {
			return ErrBackupTarget
		}
	}
	if err := durablePublicationFile(p.files.database); err != nil {
		return err
	}
	if err := p.requireAbsent(); err != nil {
		return err
	}
	// 文件同步可能阻塞，返回后必须重新核对原资格；尚未发布的副本不能在失权后继续创建最终名字。
	if err := check(); err != nil {
		return err
	}
	if err := p.file.Check(); err != nil {
		return ErrBackupTarget
	}
	p.outcome = PublicationUnknown
	if unix.Linkat(fd, p.tempName, fd, p.finalName, 0) != nil {
		return ErrBackupPublication
	}
	p.outcome = PublicationLinked
	// 硬链接已成功就是发布事实；后续取消或目录同步失败不能再删除或改写最终目标。
	if unix.Unlinkat(fd, p.tempName, 0) != nil {
		return ErrBackupPublication
	}
	if p.files.directory.Sync() != nil {
		return ErrBackupPublication
	}
	p.outcome = PublicationDurable
	return nil
}

// finish 业务作用：实际目标C退出之后仅撤销本次候选，最后关闭目录与稳定锁，未确认资源保留原锚点。
// 参数说明: 无。
// 返回：原资源与精确临时材料收口才nil；最终目标永不删除，未知C或文件关闭保留进程权威且不重试。
func (p *publicationState) finish() error {
	if p == nil || p.finished {
		return nil
	}
	p.finished = true
	p.retained = true
	var observed error
	if p.file != nil {
		// 打开失败或宿主异常也可能已经取得C句柄；先加入原文件登记中的所有真实owner，禁止先删仍在访问的候选。
		p.file.state.mu.Lock()
		owners := make([]*ConnectionOwner, 0, len(p.file.state.nativeOwners)+1)
		for _, state := range p.file.state.nativeOwners {
			owners = append(owners, &ConnectionOwner{state: state})
		}
		p.file.state.mu.Unlock()
		if p.target != nil {
			owners = append(owners, p.target)
		}
		for _, owner := range owners {
			err := owner.Close(context.Background())
			snapshot, _ := owner.Snapshot()
			if !snapshot.Closed {
				return ErrBackupClose
			}
			p.targetClosed = true
			if err != nil {
				observed = ErrBackupClose
			}
		}
	}
	if p.files.directory != nil && p.tempName != "" {
		fd := int(p.files.directory.Fd())
		var stat unix.Stat_t
		err := unix.Fstatat(fd, p.tempName, &stat, unix.AT_SYMLINK_NOFOLLOW)
		if err == nil {
			if stat.Mode&unix.S_IFMT != unix.S_IFREG || uint64(stat.Dev) != p.identityDev || stat.Ino != p.identityIno || stat.Uid != uint32(os.Geteuid()) {
				p.retained = true
				return ErrBackupCleanup
			}
			for _, suffix := range []string{"-wal", "-shm", "-journal", ""} {
				var material unix.Stat_t
				err := unix.Fstatat(fd, p.tempName+suffix, &material, unix.AT_SYMLINK_NOFOLLOW)
				if err == unix.ENOENT {
					continue
				}
				private := validPrivateFile(material)
				if suffix == "" {
					private = material.Mode&unix.S_IFMT == unix.S_IFREG && material.Uid == uint32(os.Geteuid()) && material.Mode&0077 == 0 && uint64(material.Dev) == p.identityDev && material.Ino == p.identityIno && material.Nlink >= 1 && material.Nlink <= 2
				}
				if err != nil || !private || unix.Unlinkat(fd, p.tempName+suffix, 0) != nil {
					p.retained = true
					return ErrBackupCleanup
				}
			}
		} else if err != unix.ENOENT {
			p.retained = true
			return ErrBackupCleanup
		}
		if p.files.directory.Sync() != nil {
			return ErrBackupCleanup
		}
	}
	if p.file != nil {
		p.file.StopAdmission()
		if p.root != nil {
			p.root.release()
		}
		if err := p.file.Close(context.Background()); err != nil {
			snapshot, _ := p.file.Snapshot()
			if !snapshot.Closed {
				return ErrBackupCleanup
			}
			observed = ErrBackupCleanup
		}
	} else {
		if err := p.files.close(); err != nil {
			p.retained = true
			return err
		}
		releaseFileReservation(p.destination, p.reservation)
	}
	p.retained = false
	return observed
}
