package nafka

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"slices"
	"sync"
)

type mysqlCheckpointAuthority struct {
	conn *sql.Conn
	id   uint64
	name string
}

type mysqlCheckpointLease struct {
	mu        sync.Mutex
	store     *MySQLCheckpointStore
	authority mysqlCheckpointAuthority
	current   ReplayCheckpoint
	fenced    bool
}

// Claim 业务作用：以原生 MySQL 会话独占任务并持久化下一个所有权代次。
// 参数说明：
// - ctx：取得专用会话、验证并持久化的共同期限。
// - initial：冻结计划尚未推进的完整初始 checkpoint。
// 返回：可证实的独占 lease。竞争、原合同不一致或持久结果未知时不交付推进权。
func (s *MySQLCheckpointStore) Claim(ctx context.Context, initial ReplayCheckpoint) (CheckpointLease, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	if err := validateCheckpointClaim(initial); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	conn, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			_ = s.discardAuthority(conn)
		}
	}()
	if err := s.validateServer(ctx, conn); err != nil {
		return nil, err
	}
	if err := s.validateSchema(ctx, conn); err != nil {
		return nil, err
	}
	authority, err := s.acquireAuthority(ctx, conn, initial.TaskID)
	if err != nil {
		return nil, err
	}
	previous, err := s.read(ctx, conn, initial.TaskID)
	if err != nil {
		return nil, err
	}
	next, err := claimedCheckpoint(initial, previous)
	if err != nil {
		return nil, err
	}
	// 持有实际会话锁后才允许条件写入，只有下一代完整持久事实确认才公开推进权。
	if err := s.persist(ctx, authority, previous, next); err != nil {
		return nil, err
	}
	transferred = true
	return &mysqlCheckpointLease{
		store:     s,
		authority: authority,
		current:   next,
	}, nil
}

// lockName 业务作用：以跨语言确定顺序区分数据库、表、命名空间及稳定任务的原生锁。
// 参数说明：
// - taskID：已校验的任务标识。
// 返回：由 NSKMYL01 大端规范正文派生的 64 字节 SHA-256 十六进制锁名。
func (s *MySQLCheckpointStore) lockName(taskID string) string {
	payload := []byte("NSKMYL01")
	for _, value := range [...]string{s.database, mysqlCheckpointTable, s.namespace, taskID} {
		payload = appendReplayText(payload, value)
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

// acquireAuthority 业务作用：在同一真实会话取得独占任务锁并记录服务器连接编号。
// 参数说明：
// - ctx：取得命名锁的原生期限。
// - conn：当前专属物理 MySQL 会话。
// - taskID：当前命名空间内的稳定任务。
// 返回：已确认的原生权限。竞争立即拒绝，未确认的获取由调用方关闭原会话后回收。
func (s *MySQLCheckpointStore) acquireAuthority(ctx context.Context, conn *sql.Conn, taskID string) (mysqlCheckpointAuthority, error) {
	const query = "SELECT CAST(GET_LOCK(?,0) AS SIGNED),CAST(CONNECTION_ID() AS UNSIGNED)"
	name := s.lockName(taskID)
	var acquired sql.NullInt64
	var id uint64
	if err := conn.QueryRowContext(ctx, query, name).Scan(&acquired, &id); err != nil {
		return mysqlCheckpointAuthority{}, mysqlCheckpointQueryError(ctx, err)
	}
	if acquired.Valid && acquired.Int64 == 0 {
		return mysqlCheckpointAuthority{}, ErrCheckpointBusy
	}
	if !acquired.Valid || acquired.Int64 != 1 || id == 0 {
		return mysqlCheckpointAuthority{}, ErrCheckpointIO
	}
	return mysqlCheckpointAuthority{
		conn: conn,
		id:   id,
		name: name,
	}, nil
}

// verifyAuthority 业务作用：确认服务器当前将命名锁归于取得权威的原物理连接。
// 参数说明：
// - ctx：此次原生复验期限。
// - authority：取得任务锁时冻结的连接编号和名称。
// 返回：服务器连接编号与锁归属完全匹配时成功，旧句柄或失去锁时拒绝。
func (s *MySQLCheckpointStore) verifyAuthority(ctx context.Context, authority mysqlCheckpointAuthority) error {
	const query = "SELECT CAST(CONNECTION_ID() AS UNSIGNED),CAST(IS_USED_LOCK(?) AS UNSIGNED)"
	var actual uint64
	var owner sql.Null[uint64]
	if err := authority.conn.QueryRowContext(ctx, query, authority.name).Scan(&actual, &owner); err != nil {
		return mysqlCheckpointQueryError(ctx, err)
	}
	if actual != authority.id || !owner.Valid || owner.V != authority.id {
		return ErrCheckpointFenced
	}
	return nil
}

// persist 业务作用：以同一 SQL 约束原会话、任务锁和完整旧正文，发布一份新的持久事实。
// 参数说明：
// - ctx：尝试条件写入及读回确认的共同期限。
// - authority：原独占锁的实际 MySQL 会话。
// - previous：必须与数据库旧行逐字节相同的已确认进度，首次写入时为空。
// - next：拟发布的新完整进度。
// 返回：恰好一行且读回完全一致后成功。条件不成立拒绝，执行或读回未确认返回未知。
func (s *MySQLCheckpointStore) persist(ctx context.Context, authority mysqlCheckpointAuthority,
	previous *ReplayCheckpoint, next ReplayCheckpoint) error {
	body, err := next.Encode()
	if err != nil {
		return err
	}
	namespace, task := []byte(s.namespace), []byte(next.TaskID)
	var result sql.Result
	if previous == nil {
		const insert = "INSERT INTO nasa_kafka_checkpoint(namespace,task_id,generation,revision,body) SELECT ?,?,?,?,? WHERE CONNECTION_ID()=? AND IS_USED_LOCK(?)=CONNECTION_ID()"
		// 首次行只允许当前锁的物理会话插入，不覆盖任何已有任务正文。
		result, err = authority.conn.ExecContext(ctx, insert, namespace, task, next.Generation, next.Revision, body, authority.id, authority.name)
	} else {
		const update = "UPDATE nasa_kafka_checkpoint SET generation=?,revision=?,body=? WHERE namespace=? AND task_id=? AND generation=? AND revision=? AND body=? AND CONNECTION_ID()=? AND IS_USED_LOCK(?)=CONNECTION_ID()"
		old, encodeErr := previous.Encode()
		if encodeErr != nil {
			return encodeErr
		}
		// 将完整正文与会话授权放入同一条件写，避免查询与更新之间失权或覆盖外部状态。
		result, err = authority.conn.ExecContext(ctx, update, next.Generation, next.Revision, body,
			namespace, task, previous.Generation, previous.Revision, old, authority.id, authority.name)
	}
	if err != nil {
		return ErrCheckpointOutcomeUnknown
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return ErrCheckpointOutcomeUnknown
	}
	if changed != 1 {
		return ErrCheckpointFenced
	}
	confirmed, err := s.read(ctx, authority.conn, next.TaskID)
	if err != nil || !mysqlCheckpointEqual(next, confirmed) {
		// 服务端确认影响行数仍不足以发布错误的正文，读回不能证明完整事实时保持未知。
		return ErrCheckpointOutcomeUnknown
	}
	return nil
}

// mysqlCheckpointEqual 业务作用：按持久事实比较完整身份、代次、修订及每个分区的进度。
// 参数说明：
// - expected：本会话要确认的 checkpoint。
// - actual：由实际 MySQL 行读回的快照。
// 返回：完整正文及元数据与预期一致时为 true。
func mysqlCheckpointEqual(expected ReplayCheckpoint, actual *ReplayCheckpoint) bool {
	return actual != nil && expected.TaskID == actual.TaskID && expected.ContractFingerprint == actual.ContractFingerprint &&
		expected.Generation == actual.Generation && expected.Revision == actual.Revision &&
		slices.Equal(expected.Positions, actual.Positions)
}

// discardAuthority 业务作用：关闭持有或可能持有锁的物理会话，再归还本地配额。
// 参数说明：
// - conn：曾用于取得原生权威的专用连接。
// 返回：会话从池中永久移除后成功；任何可能携带原锁的连接不会被复用。
func (s *MySQLCheckpointStore) discardAuthority(conn *sql.Conn) error {
	// 普通 Conn.Close 可能只把物理会话退回池，必须让驱动销毁原 socket 才能释放任务锁。
	discard := conn.Raw(func(any) error {
		return driver.ErrBadConn
	})
	closeErr := conn.Close()
	<-s.slots
	if discard != nil && !errors.Is(discard, driver.ErrBadConn) && !errors.Is(discard, sql.ErrConnDone) ||
		closeErr != nil && !errors.Is(closeErr, sql.ErrConnDone) {
		return ErrCheckpointIO
	}
	return nil
}

// Checkpoint 业务作用：取得本次 MySQL lease 最后一份实际确认进度。
// 参数说明: 无。
// 返回：独立快照，关闭或失权后也只表示最后确认的历史事实。
func (l *mysqlCheckpointLease) Checkpoint() ReplayCheckpoint {
	l.mu.Lock()
	defer l.mu.Unlock()
	current := l.current
	current.Positions = slices.Clone(current.Positions)
	return current
}

// Verify 业务作用：在下一次业务副作用前核对持久会话、任务锁及实际行。
// 参数说明：
// - ctx：本次复验的调用范围。
// 返回：当前状态仍匹配时成功；已知失权或没有可靠证据时停止该 lease。
func (l *mysqlCheckpointLease) Verify(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.active(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, l.store.timeout)
	defer cancel()
	return l.verify(ctx)
}

// active 业务作用：在开始新的持久操作前阻止已关闭或确认失权的 lease。
// 参数说明：
// - ctx：调用提供的上下文。
// 返回：仍有本地操作资格且上下文未取消时成功。
func (l *mysqlCheckpointLease) active(ctx context.Context) error {
	if l.authority.conn == nil {
		return ErrCheckpointClosed
	}
	if l.fenced {
		return ErrCheckpointFenced
	}
	return checkpointContext(ctx)
}

// verify 业务作用：在同一 lease 互斥门内读取最新原生权限和全量持久证据。
// 参数说明：
// - ctx：当前复验与后续准备共享的期限。
// 返回：真实会话、表与完整进度匹配才成功；不能证明时永久封闭原 lease。
func (l *mysqlCheckpointLease) verify(ctx context.Context) error {
	conn := l.authority.conn
	err := l.store.validateServer(ctx, conn)
	if err == nil {
		err = l.store.validateSchema(ctx, conn)
	}
	if err == nil {
		err = l.store.verifyAuthority(ctx, l.authority)
	}
	if err == nil {
		var actual *ReplayCheckpoint
		actual, err = l.store.read(ctx, conn, l.current.TaskID)
		if err == nil && !mysqlCheckpointEqual(l.current, actual) {
			err = ErrCheckpointFenced
		}
	}
	if err != nil {
		// 连接活着也不能替代真实锁与持久事实，初次失权后不能从旧 lease 重试。
		l.fenced = true
	}
	return err
}

// Advance 业务作用：在同一实际拥有者和完整旧正文条件下持久推进安全前缀。
// 参数说明：
// - ctx：本次原生写入的共同期限。
// - expectedRevision：业务最后观察到的持久序号。
// - positions：保留原合同的完整分区进度。
// 返回：新进度由服务端确认后才发布，结果未知时封闭旧 lease。
func (l *mysqlCheckpointLease) Advance(ctx context.Context, expectedRevision uint64, positions []ReplayPosition) (ReplayCheckpoint, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.active(ctx); err != nil {
		return ReplayCheckpoint{}, err
	}
	next, err := advanceCheckpoint(l.current, expectedRevision, positions)
	if err != nil {
		return ReplayCheckpoint{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, l.store.timeout)
	defer cancel()
	if err := l.verify(ctx); err != nil {
		return ReplayCheckpoint{}, err
	}
	if err := ctx.Err(); err != nil {
		return ReplayCheckpoint{}, err
	}
	if err := l.store.persist(ctx, l.authority, &l.current, next); err != nil {
		// SQL 未取得完整确认后停止旧代次，保留最后一次实际确认的内存快照。
		l.fenced = true
		return ReplayCheckpoint{}, err
	}
	l.current = next
	next.Positions = slices.Clone(next.Positions)
	return next, nil
}

// Close 业务作用：撤销原 lease，并真实关闭曾取得 MySQL 会话锁的物理连接。
// 参数说明: 无。
// 返回：原会话已归还后成功，重复关闭无副作用。
func (l *mysqlCheckpointLease) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.authority.conn == nil {
		return nil
	}
	conn := l.authority.conn
	l.authority.conn = nil
	return l.store.discardAuthority(conn)
}
