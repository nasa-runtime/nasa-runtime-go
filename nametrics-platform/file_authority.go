package nametrics_platform

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync/atomic"
)

var (
	// ErrAuthorityLost 表示活动 owner 的原占有证据已终止或目标身份变化。
	ErrAuthorityLost = errors.New("nametrics-platform: platform write authority is absent")
	// ErrAuthorityHeld 表示另一进程已经取得同一个共享 owner 锁。
	ErrAuthorityHeld = errors.New("nametrics-platform: another platform owner holds the lock")
	// ErrPlatformFile 表示平台明确授权的文件读写或提交失败。
	ErrPlatformFile = errors.New("nametrics-platform: platform file operation failed")
	// ErrUnsupported 表示当前运行环境无法提供请求的平台原生操作。
	ErrUnsupported = errors.New("nametrics-platform: platform operation is unsupported")
)

// FileAuthority 固定原部署和一个平台副本共同使用的实际锁文件。
type FileAuthority struct {
	state *fileAuthorityState
}

// Authority 由组件提供同一部署的独占写入护栏，防止调用方绕过物理或集群所有权。
type Authority interface {
	// guard 业务作用：确认本部署权威后在原操作退出前保留责任。
	// 参数说明：
	// - ctx：副作用预算。
	// - action：已固定的实际写入主体。
	// 返回：原动作终态或确定失权。
	guard(ctx context.Context, action func(context.Context) error) error
	// scope 业务作用：交付当前权威绑定的不可变部署范围。
	// 参数说明: 无。
	// 返回：原范围，非法权威返回空。
	scope() *scopeState
	// freeze 业务作用：固定权威原句柄，调用者重新赋值不会改绑资源。
	// 参数说明: 无。
	// 返回：保留同一物理占有的独立句柄。
	freeze() Authority
}

type fileAuthorityState struct {
	scope    *scopeState
	path     string
	identity os.FileInfo
	file     *os.File
	slot     chan struct{}
	stopping atomic.Bool
	closeErr error
}

// OpenFileAuthority 业务作用：为非 Kubernetes 控制器取得共享文件上的独立进程排他权。
// 参数说明：
// - scope：已经固定的原部署范围。
// - filename：所有副本必须共同使用的实际锁文件路径。
// 返回：已锁定的原文件，争用、不支持或路径无效时拒绝，不截断现有文件。
func OpenFileAuthority(scope *Scope, filename string) (*FileAuthority, error) {
	if scope == nil || scope.state == nil || !validPlatformFile(filename) {
		return nil, ErrInvalid
	}
	file, err := lockPlatformFile(filename)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, ErrPlatformFile
	}
	// 同名路径必须仍指向取锁的原物理文件，替换或移除后不能再代表排他权。
	visible, err := os.Lstat(filename)
	if err != nil || !visible.Mode().IsRegular() || !os.SameFile(info, visible) {
		_ = file.Close()
		return nil, ErrAuthorityLost
	}
	return &FileAuthority{state: &fileAuthorityState{
		scope:    scope.state,
		path:     filename,
		identity: info,
		file:     file,
		slot:     make(chan struct{}, 1),
	}}, nil
}

// scope 业务作用：用真正取锁的原范围限制后续发布者。
// 参数说明: 无。
// 返回：被冻结的部署身份，空权威不提供范围。
func (a *FileAuthority) scope() *scopeState {
	if a == nil || a.state == nil {
		return nil
	}
	return a.state.scope
}

// freeze 业务作用：保留已取得的原文件锁句柄供托管动作复验。
// 参数说明: 无。
// 返回：同一物理占有的独立句柄。
func (a *FileAuthority) freeze() Authority {
	frozen := *a
	return &frozen
}

// guard 业务作用：每次外部副作用前复验原锁，然后持续持有直到本次操作实际退出。
// 参数说明：
// - ctx：受理和实际操作使用的取得预算。
// - action：仅由内部平台组件构造的原写入动作。
// 返回：原动作结果或失权/取消。不能在本次真实责任未结束时释放锁。
func (a *FileAuthority) guard(ctx context.Context, action func(context.Context) error) error {
	if a == nil || a.state == nil || ctx == nil || action == nil {
		return ErrInvalid
	}
	s := a.state
	if s.stopping.Load() {
		return ErrAuthorityLost
	}
	select {
	case s.slot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() {
		<-s.slot
	}()
	if s.stopping.Load() {
		return ErrAuthorityLost
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	visible, err := os.Lstat(s.path)
	if err != nil || !visible.Mode().IsRegular() || !os.SameFile(visible, s.identity) {
		// 原 inode 缺席或路径换代后持续拒绝外部副作用，不重新打开同名位置获取隐式权威。
		s.stopping.Store(true)
		return ErrAuthorityLost
	}
	return action(ctx)
}

// Close 业务作用：先撤销新增平台写入，再等在途动作归还实际文件锁。
// 参数说明: 无。
// 返回：幂等关闭结果；原锁文件保持原位置供同 inode 的后续进程竞争。
func (a *FileAuthority) Close() error {
	if a == nil || a.state == nil {
		return ErrInvalid
	}
	s := a.state
	// 先关闭新受理，再等待真实动作退出，共享锁不能被观察者提前释放。
	s.stopping.Store(true)
	s.slot <- struct{}{}
	defer func() {
		<-s.slot
	}()
	if s.file != nil {
		if err := s.file.Close(); err != nil {
			s.closeErr = ErrPlatformFile
		}
		s.file = nil
	}
	return s.closeErr
}

// String 业务作用：只提供文件权威类型，不展开实际锁路径和平台归属。
// 参数说明: 无。
// 返回：稳定的安全诊断文本。
func (a FileAuthority) String() string {
	return "nametrics_platform.FileAuthority"
}

// GoString 业务作用：详细诊断仍保留文件权威隐私。
// 参数说明: 无。
// 返回：固定类型文本。
func (a FileAuthority) GoString() string {
	return a.String()
}

// LogValue 业务作用：结构化日志仅交付文件权威固定类型。
// 参数说明: 无。
// 返回：不含路径和真实文件身份的值。
func (a FileAuthority) LogValue() slog.Value {
	return slog.StringValue(a.String())
}
