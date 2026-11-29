package naobject

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"
)

const s3DiskCleanupPoll = 5 * time.Second

// ErrS3DiskStagingClosed 表示该实例已收口磁盘准入，当前请求未取得本代目录的借用权。
var ErrS3DiskStagingClosed = errors.New("S3 disk staging is closed")

type s3DiskOwner struct {
	mu         sync.Mutex
	root       *os.Root
	active     sync.WaitGroup
	cancel     context.CancelFunc
	wake       chan struct{}
	done       chan struct{}
	closeErr   error
	cleanupErr error
}

// borrowDiskRoot 业务作用：在本代暂存生命周期内持有实际目录，直到当前上传或合并退出。
// 参数说明：
// - create：首次使用时是否建立宿主配置的目录。
// 返回：固定物理根及归还动作；关闭已经开始时拒绝新的磁盘责任。
func (a *NasaAwsS3) borrowDiskRoot(create bool) (*os.Root, func(), error) {
	owner := &a.disk
	owner.mu.Lock()
	defer owner.mu.Unlock()
	// 关闭先收回准入，再在同一原根下等待已开始的动作，避免迟到调用重新打开路径。
	if owner.done != nil {
		return nil, nil, ErrS3DiskStagingClosed
	}
	if owner.root == nil {
		if create {
			if err := os.MkdirAll(a.s3.ChunkPath, 0o700); err != nil {
				return nil, nil, ioErr("准备 S3 暂存根失败: %v", err)
			}
		}
		root, err := os.OpenRoot(a.s3.ChunkPath)
		if err != nil {
			return nil, nil, err
		}
		owner.root = root
	}
	owner.active.Add(1)
	return owner.root, owner.active.Done, nil
}

// CloseDiskStaging 业务作用：停止本代 S3 磁盘准入，排干已接纳请求和磁盘回收。
// 参数说明：
// - ctx：等待实际退出的期限，超时后可再次等待。
// 返回：所有已接纳动作释放原目录后成功；超时期间原目录仍由本代持有。
func (a *NasaAwsS3) CloseDiskStaging(ctx context.Context) error {
	owner := &a.disk
	owner.mu.Lock()
	if owner.done == nil {
		// 先封闭借用路径，再撤销清理轮询；持久登记留给下一代按原时钟处理。
		owner.done = make(chan struct{})
		if owner.cancel != nil {
			owner.cancel()
		}
		go owner.finish()
	}
	done := owner.done
	owner.mu.Unlock()
	select {
	case <-done:
		return owner.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// finish 业务作用：在开始关闭之后等待原目录的全部持有者真实退出。
// 参数说明: 无。
// 返回：发送可重复观察的关闭结果，调用之后不再允许借用。
func (owner *s3DiskOwner) finish() {
	owner.active.Wait()
	if owner.root != nil {
		owner.closeErr = owner.root.Close()
	}
	close(owner.done)
}

// DiskStagingCleanupError 业务作用：观察最近一轮原目录回收中需要宿主处理的错误。
// 参数说明: 无。
// 返回：最近一轮回收错误；未运行或成功回收时为 nil。
func (a *NasaAwsS3) DiskStagingCleanupError() error {
	owner := &a.disk
	owner.mu.Lock()
	defer owner.mu.Unlock()
	return owner.cleanupErr
}

// scheduleDiskCleanup 业务作用：由本代唯一的清理协程处理已持久登记的过期责任。
// 参数说明：
// - root：已借用的原物理目录。
// 返回：通知原协程重读登记；正在关闭时由后续 owner 接续持久记录。
func (a *NasaAwsS3) scheduleDiskCleanup(root *os.Root) {
	owner := &a.disk
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.done != nil {
		return
	}
	if owner.cancel == nil {
		ctx, cancel := context.WithCancel(context.Background())
		owner.cancel = cancel
		owner.wake = make(chan struct{}, 1)
		owner.active.Add(1)
		go owner.run(ctx, root, owner.wake)
	}
	select {
	case owner.wake <- struct{}{}:
	default:
	}
}

// run 业务作用：在固定物理根上等待最近到期记录，并周期检查其它进程留下的持久责任。
// 参数说明：
// - ctx：本代关闭时取消的清理范围。
// - root：本代一直持有的物理目录。
// - wake：同代新登记的合并唤醒信号。
// 返回：取消后退出，包括已经开始的磁盘写入。
func (owner *s3DiskOwner) run(ctx context.Context, root *os.Root, wake <-chan struct{}) {
	defer owner.active.Done()
	for ctx.Err() == nil {
		delay, err := sweepS3DiskChunks(ctx, root)
		if ctx.Err() != nil {
			return
		}
		owner.mu.Lock()
		owner.cleanupErr = err
		owner.mu.Unlock()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
		case <-wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// sweepS3DiskChunks 业务作用：在同一物理根的排他锁下兑现所有到期代次的回收责任。
// 参数说明：
// - ctx：允许开始新的回收动作的期限。
// - root：当前清理 owner 持有的原暂存根。
// 返回：最迟再次检查的等待时长，以及可观察的首个未完成原因。
func sweepS3DiskChunks(ctx context.Context, root *os.Root) (time.Duration, error) {
	lock, err := lockChunkConf(ctx, root)
	if err != nil {
		return s3DiskCleanupPoll, err
	}
	defer lock.Close()
	entries, err := chunkConfRead(root)
	if err != nil {
		return s3DiskCleanupPoll, err
	}
	now := time.Now()
	delay := s3DiskCleanupPoll
	initial := len(entries)
	var first error
	for name, entry := range entries {
		if ctx.Err() != nil {
			break
		}
		if entry.Generation == "" {
			continue
		}
		remaining := time.UnixMilli(entry.ExpiresAt).Sub(now)
		if remaining > 0 {
			delay = min(delay, remaining)
			continue
		}
		// 已到期仍须核对持久代次及 inode，单条冲突保留证据且不阻挡其他分片。
		if err := retireS3DiskChunk(root, name, entry); err != nil {
			if first == nil {
				first = err
			}
			continue
		}
		delete(entries, name)
	}
	if len(entries) != initial {
		// 已发生的物理清理须完成登记提交，即使等待本代关闭的调用已经超时。
		first = errors.Join(first, chunkConfWrite(root, entries))
	}
	return delay, first
}
