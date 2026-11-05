package cacheable

import "context"

// localWrite 只存活于已受理写入的真实执行期间，撤销回填权不归还执行责任。
type localWrite struct {
	identity string
	revoked  bool
}

// reserveWrite 业务作用：在 owner 锁内登记一个本地写入权，供精确失效撤销。
// 参数说明：
// - identity：包含场景、代际和 key 的内部身份。
// 返回：仅由当前写入持有的票据；调用前已占操作或回源额度，不额外创建等待任务。
func (s *localOwnerState) reserveWrite(identity string) *localWrite {
	write := &localWrite{identity: identity}
	entries := s.writes[identity]
	if entries == nil {
		entries = make(map[*localWrite]struct{})
		s.writes[identity] = entries
	}
	entries[write] = struct{}{}
	s.writing++
	return write
}

// beginWrite 业务作用：在执行用户编码器前复验写入准入，并冻结可被删除操作撤销的回填权。
// 参数说明：
// - ctx：当前写入的调用预算。
// - scene：写入所属场景。
// - generation：操作准入时取得的场景代际。
// - key：已经通过长度校验的业务 key。
// 返回：仍允许写入时返回票据；取消、关闭或 Clear 先发生时拒绝，不执行编码器。
func (s *localOwnerState) beginWrite(ctx context.Context, scene *localSceneState, generation uint64, key string) (*localWrite, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 准入之前已经失去 owner 或场景权威的操作不能再开始用户编码工作。
	if s.closed {
		return nil, ErrLocalClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if scene.generation != generation {
		return nil, ErrLocalSuperseded
	}
	return s.reserveWrite(scene.identity(generation, key)), nil
}

// finishWrite 业务作用：在写入正文及编码器实际退出后清除票据，避免按历史 key 保留墓碑。
// 参数说明：
// - write：本执行唯一拥有的票据，必须在 owner 锁内结束。
// 返回：删除票据；同身份没有其它真实写入时同时释放身份项。
func (s *localOwnerState) finishWrite(write *localWrite) {
	entries := s.writes[write.identity]
	delete(entries, write)
	s.writing--
	if len(entries) == 0 {
		delete(s.writes, write.identity)
	}
}

// releaseWrite 业务作用：为手动 Put 的正常、错误和异常退出释放同一写入票据。
// 参数说明：
// - write：当前 Put 已经登记的票据。
// 返回：无返回值；只释放本票据，操作容量由调用方在全部收尾后另行归还。
func (s *localOwnerState) releaseWrite(write *localWrite) {
	s.mu.Lock()
	s.finishWrite(write)
	s.mu.Unlock()
}

// revokeWrites 业务作用：在删除当前副本前撤销所有已登记同身份写入的发布资格。
// 参数说明：
// - identity：需要失效的场景代际与 key，调用方持有 owner 锁。
// 返回：不取消或移除实际执行，不释放额度；后续准入可以取得新票据，不保留永久代际表。
func (s *localOwnerState) revokeWrites(identity string) {
	for write := range s.writes[identity] {
		write.revoked = true
	}
}
