//go:build unix

package nafka

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"golang.org/x/sys/unix"
)

const maxActiveFileCheckpoints = 1024

// FileCheckpointStore 在同一个受控 POSIX 目录中使用可跨语言持有的实际任务锁和 checkpoint。
type FileCheckpointStore struct {
	root string
}

type fileCheckpointLease struct {
	mu      sync.Mutex
	store   *FileCheckpointStore
	lock    *fileCheckpointLock
	current ReplayCheckpoint
	fenced  bool
}

type fileCheckpointLock struct {
	path   string
	file   *os.File
	info   os.FileInfo
	locked bool
}

var activeFileCheckpoints = struct {
	sync.Mutex
	paths map[string]struct{}
}{
	paths: make(map[string]struct{}),
}

// NewFileCheckpointStore 业务作用：固定受控本地目录供任务独占、持久推进和跨进程恢复。
// 参数说明：
// - root：应用明确授予回放存储使用的本地目录。
// 返回：规范化的实际根目录，缺失目录以 0700 创建，不可使用时拒绝。
func NewFileCheckpointStore(root string) (*FileCheckpointStore, error) {
	if root == "" {
		return nil, ErrCheckpointConfig
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, ErrCheckpointIO
	}
	path, err := filepath.Abs(root)
	if err != nil {
		return nil, ErrCheckpointIO
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return nil, ErrCheckpointIO
	}
	info, err := os.Stat(path)
	if err != nil || !info.IsDir() {
		return nil, ErrCheckpointIO
	}
	return &FileCheckpointStore{root: path}, nil
}

// Load 业务作用：读取已持久化的真实确认进度，不打开任务权限的原生锁文件。
// 参数说明：
// - ctx：本次读取进入磁盘前的上下文。
// - taskID：稳定任务名。
// 返回：实际文件的独立快照。不存在时返回 nil，损坏、未激活或错任务时拒绝。
func (s *FileCheckpointStore) Load(ctx context.Context, taskID string) (*ReplayCheckpoint, error) {
	if s == nil || s.root == "" || !validReplayTask(taskID) {
		return nil, ErrCheckpointConfig
	}
	if err := checkpointContext(ctx); err != nil {
		return nil, err
	}
	name := filepath.Join(s.root, fileCheckpointKey(taskID)+".checkpoint")
	fd, err := unix.Open(name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, ErrCheckpointIO
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, ErrCheckpointIO
	}
	archive, err := io.ReadAll(io.LimitReader(file, MaxReplayCheckpointBytes+1))
	if err != nil {
		return nil, ErrCheckpointIO
	}
	checkpoint, err := DecodeReplayCheckpoint(archive)
	if err != nil {
		return nil, err
	}
	if checkpoint.TaskID != taskID || checkpoint.Generation == 0 {
		return nil, ErrCheckpointCorrupt
	}
	return &checkpoint, nil
}

// Claim 业务作用：持有同一任务的 POSIX 独占锁，并在交付推进权前持久化新代次。
// 参数说明：
// - ctx：接管进入磁盘前的上下文。
// - initial：原回放计划的完整初始 checkpoint。
// 返回：独占 lease。其它所有者、错误合同、损坏数据或未知写入均不授权。
func (s *FileCheckpointStore) Claim(ctx context.Context, initial ReplayCheckpoint) (CheckpointLease, error) {
	if s == nil || s.root == "" {
		return nil, ErrCheckpointConfig
	}
	if err := validateCheckpointClaim(initial); err != nil {
		return nil, err
	}
	if err := checkpointContext(ctx); err != nil {
		return nil, err
	}
	path := filepath.Join(s.root, fileCheckpointKey(initial.TaskID)+".lock")
	lock, err := acquireFileCheckpointLock(path)
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			_ = lock.release()
		}
	}()
	previous, err := s.Load(ctx, initial.TaskID)
	if err != nil {
		return nil, err
	}
	next, err := claimedCheckpoint(initial, previous)
	if err != nil {
		return nil, err
	}
	if err := checkpointContext(ctx); err != nil {
		return nil, err
	}
	// 新代次必须落盘后才能交付。失败时归还实际锁，后续只能从持久事实重新取得权限。
	if err := s.persist(next); err != nil {
		return nil, err
	}
	transferred = true
	return &fileCheckpointLease{
		store:   s,
		lock:    lock,
		current: next,
	}, nil
}

// fileCheckpointKey 业务作用：将合法任务名映射为各端共用且没有路径语义的文件前缀。
// 参数说明：
// - taskID：已通过共同任务标识规则的稳定任务名。
// 返回：可用于 checkpoint 和锁文件名的 SHA-256 小写十六进制。
func fileCheckpointKey(taskID string) string {
	checksum := sha256.Sum256([]byte(taskID))
	return hex.EncodeToString(checksum[:])
}

// persist 业务作用：按同步完整正文、原子替换及同步目录的顺序发布持久进度。
// 参数说明：
// - checkpoint：当前独占任务拟持久化的完整快照。
// 返回：所有原生持久化步骤确认后成功，文件系统中途失败返回未知。
func (s *FileCheckpointStore) persist(checkpoint ReplayCheckpoint) error {
	archive, err := checkpoint.Encode()
	if err != nil {
		return err
	}
	key := fileCheckpointKey(checkpoint.TaskID)
	file, err := os.CreateTemp(s.root, key+".pending-")
	if err != nil {
		return ErrCheckpointOutcomeUnknown
	}
	// 暂存文件从未获得推进权，只释放这次写入实际创建的精确文件。
	defer os.Remove(file.Name())
	_, writeErr := file.Write(archive)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		return ErrCheckpointOutcomeUnknown
	}
	target := filepath.Join(s.root, key+".checkpoint")
	// 必须先拥有已同步的完整快照，才能替换旧文件并同步目录项。
	if err := os.Rename(file.Name(), target); err != nil {
		return ErrCheckpointOutcomeUnknown
	}
	directory, err := os.Open(s.root)
	if err != nil {
		return ErrCheckpointOutcomeUnknown
	}
	syncErr := directory.Sync()
	closeErr = directory.Close()
	if syncErr != nil || closeErr != nil {
		return ErrCheckpointOutcomeUnknown
	}
	return nil
}

// acquireFileCheckpointLock 业务作用：先登记规范路径，再取得整个任务文件的非阻塞 POSIX 写锁。
// 参数说明：
// - path：受控目录中由同一任务摘要唯一确定的锁文件。
// 返回：实际跨进程独占锁。同进程冲突在打开 descriptor 前拒绝。
func acquireFileCheckpointLock(path string) (*fileCheckpointLock, error) {
	activeFileCheckpoints.Lock()
	if _, exists := activeFileCheckpoints.paths[path]; exists {
		activeFileCheckpoints.Unlock()
		return nil, ErrCheckpointBusy
	}
	if len(activeFileCheckpoints.paths) >= maxActiveFileCheckpoints {
		activeFileCheckpoints.Unlock()
		return nil, ErrCheckpointCapacity
	}
	// fcntl 锁属于进程，第二个 descriptor 的关闭可能解除旧锁，登记必须先于任何打开。
	activeFileCheckpoints.paths[path] = struct{}{}
	activeFileCheckpoints.Unlock()

	lock := &fileCheckpointLock{path: path}
	defer func() {
		if !lock.locked {
			_ = lock.release()
		}
	}()
	fd, err := unix.Open(path, unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, ErrCheckpointIO
	}
	lock.file = os.NewFile(uintptr(fd), path)
	lock.info, err = lock.file.Stat()
	if err != nil || !lock.info.Mode().IsRegular() {
		return nil, ErrCheckpointIO
	}
	rule := unix.Flock_t{
		Type:   unix.F_WRLCK,
		Whence: io.SeekStart,
	}
	if err := unix.FcntlFlock(lock.file.Fd(), unix.F_SETLK, &rule); err != nil {
		if errors.Is(err, unix.EACCES) || errors.Is(err, unix.EAGAIN) {
			return nil, ErrCheckpointBusy
		}
		return nil, ErrCheckpointIO
	}
	lock.locked = true
	return lock, nil
}

// release 业务作用：解除原生任务锁和 descriptor 后才归还同进程登记。
// 参数说明: 无。
// 返回：真实锁责任已经归还，原生关闭失败用固定 IO 错误表示。
func (l *fileCheckpointLock) release() error {
	var unlockErr, closeErr error
	if l.file != nil {
		if l.locked {
			rule := unix.Flock_t{
				Type:   unix.F_UNLCK,
				Whence: io.SeekStart,
			}
			unlockErr = unix.FcntlFlock(l.file.Fd(), unix.F_SETLK, &rule)
		}
		closeErr = l.file.Close()
		l.file = nil
		l.locked = false
	}
	// 保留进程登记直至旧 descriptor 已关闭，防止新 owner 的进程锁被旧关闭动作释放。
	activeFileCheckpoints.Lock()
	delete(activeFileCheckpoints.paths, l.path)
	activeFileCheckpoints.Unlock()
	if unlockErr != nil || closeErr != nil {
		return ErrCheckpointIO
	}
	return nil
}

// Checkpoint 业务作用：查看该 lease 最后一份已确认持久化的快照。
// 参数说明: 无。
// 返回：独立快照，关闭或失权后也只返回最后确认的历史事实。
func (l *fileCheckpointLease) Checkpoint() ReplayCheckpoint {
	l.mu.Lock()
	defer l.mu.Unlock()
	snapshot := l.current
	snapshot.Positions = slices.Clone(snapshot.Positions)
	return snapshot
}

// Verify 业务作用：开始新的回放副作用前检查当前实际任务锁和持久进度。
// 参数说明：
// - ctx：本轮复验的调用范围。
// 返回：当前相同代次仍有权推进时成功。失权后此 lease 永久失效。
func (l *fileCheckpointLease) Verify(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.verify(ctx)
}

// verify 业务作用：在同一 lease 的互斥门内核对锁文件及完整磁盘快照。
// 参数说明：
// - ctx：本轮复验的调用范围。
// 返回：证据不一致、存储未知或原生锁路径被替换时保护当前 lease。
func (l *fileCheckpointLease) verify(ctx context.Context) error {
	if l.lock == nil {
		return ErrCheckpointClosed
	}
	if l.fenced {
		return ErrCheckpointFenced
	}
	if err := checkpointContext(ctx); err != nil {
		return err
	}
	info, err := os.Lstat(l.lock.path)
	if err != nil || !os.SameFile(info, l.lock.info) {
		// 外部替换锁文件后，原 fd 不再保护新的任务命名空间。
		l.fenced = true
		return ErrCheckpointFenced
	}
	persisted, err := l.store.Load(ctx, l.current.TaskID)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			l.fenced = true
		}
		return err
	}
	if persisted == nil || persisted.Generation != l.current.Generation || persisted.Revision != l.current.Revision ||
		persisted.ContractFingerprint != l.current.ContractFingerprint || !slices.Equal(persisted.Positions, l.current.Positions) {
		// 持久事实已经不再是本次独占确认的快照，禁止以旧状态覆盖它。
		l.fenced = true
		return ErrCheckpointFenced
	}
	return nil
}

// Advance 业务作用：复验真实独占权，再持久化原冻结范围的单调进度。
// 参数说明：
// - ctx：推进进入磁盘前的调用范围。
// - expectedRevision：业务最后观察到的条件序号。
// - positions：完整新进度，必须保留原范围且逐分区单调。
// 返回：原生持久证据成立后才发布新的独立快照。未知写入使原 lease 永久保护。
func (l *fileCheckpointLease) Advance(ctx context.Context, expectedRevision uint64, positions []ReplayPosition) (ReplayCheckpoint, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lock == nil {
		return ReplayCheckpoint{}, ErrCheckpointClosed
	}
	if l.fenced {
		return ReplayCheckpoint{}, ErrCheckpointFenced
	}
	if err := checkpointContext(ctx); err != nil {
		return ReplayCheckpoint{}, err
	}
	next, err := advanceCheckpoint(l.current, expectedRevision, positions)
	if err != nil {
		return ReplayCheckpoint{}, err
	}
	if err := l.verify(ctx); err != nil {
		return ReplayCheckpoint{}, err
	}
	if err := checkpointContext(ctx); err != nil {
		return ReplayCheckpoint{}, err
	}
	// 只有完整落盘后才能更新内存确认。无法证明时停止该 lease 的全部后续推进。
	if err := l.store.persist(next); err != nil {
		l.fenced = true
		return ReplayCheckpoint{}, err
	}
	l.current = next
	next.Positions = slices.Clone(next.Positions)
	return next, nil
}

// Close 业务作用：让旧 lease 永久失效并归还实际任务锁。
// 参数说明: 无。
// 返回：锁真实释放后成功，重复调用无副作用。
func (l *fileCheckpointLease) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lock == nil {
		return nil
	}
	lock := l.lock
	l.lock = nil
	return lock.release()
}
