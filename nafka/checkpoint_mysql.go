package nafka

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	mysqlCheckpointTable = "nasa_kafka_checkpoint"
	mysqlCheckpointDDL   = "CREATE TABLE IF NOT EXISTS nasa_kafka_checkpoint (namespace VARBINARY(128) NOT NULL, task_id VARBINARY(128) NOT NULL, generation BIGINT NOT NULL, revision BIGINT NOT NULL, body MEDIUMBLOB NOT NULL, PRIMARY KEY(namespace,task_id)) ENGINE=InnoDB"
)

// MySQLCheckpointStore 绑定单一可写 MySQL 数据库和独立回放命名空间。
type MySQLCheckpointStore struct {
	db        *sql.DB
	database  string
	namespace string
	timeout   time.Duration
	slots     chan struct{}
	ownsDB    bool
	closed    atomic.Bool
}

// NewMySQLCheckpointStore 业务作用：固定共享 checkpoint 的 MySQL 数据库、命名空间和物理会话额度。
// 参数说明：
// - db：应用配置好认证、传输策略及默认库的 MySQL 连接池。
// - database：必须和连接选定的实际 MySQL 数据库一致。
// - namespace：用于隔离回放任务的稳定命名空间。
// - timeout：一次原生操作共用的时限，范围 100 毫秒到 60 秒。
// - capacity：同时可承接的物理会话数，范围 1 到 1024。
// 返回：独立的共享 checkpoint 存储，配置非法时不取得连接。
func NewMySQLCheckpointStore(db *sql.DB, database, namespace string, timeout time.Duration, capacity int) (*MySQLCheckpointStore, error) {
	if db == nil || !validCheckpointDatabase(database) || !validReplayTask(namespace) ||
		timeout < 100*time.Millisecond || timeout > time.Minute || capacity < 1 || capacity > 1024 {
		return nil, ErrCheckpointConfig
	}
	return &MySQLCheckpointStore{
		db:        db,
		database:  database,
		namespace: namespace,
		timeout:   timeout,
		slots:     make(chan struct{}, capacity),
	}, nil
}

// validCheckpointDatabase 业务作用：保证配置与 MySQL 元数据中看到的实际单库标识可精确比较。
// 参数说明：
// - database：应用明确配置的数据库名。
// 返回：符合共同 ASCII 和 64 字节边界的数据库名为 true。
func validCheckpointDatabase(database string) bool {
	if len(database) == 0 || len(database) > 64 {
		return false
	}
	for _, c := range database {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') &&
			(c < '0' || c > '9') && c != '_' && c != '$' && c != '-' {
			return false
		}
	}
	return true
}

// Initialize 业务作用：显式建立共同 checkpoint 表并核对服务器和表的真实持久化合同。
// 参数说明：
// - ctx：本次初始化及完整复验的共同期限。
// 返回：确认 InnoDB 表与合同一致后成功。建表裁决未知时可重新执行显式初始化。
func (s *MySQLCheckpointStore) Initialize(ctx context.Context) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	conn, err := s.open(ctx)
	if err != nil {
		return err
	}
	defer s.release(conn)
	// 只有确认当前会话连到配置的可写持久节点，才允许建表。
	if err := s.validateServer(ctx, conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, mysqlCheckpointDDL); err != nil {
		return ErrCheckpointOutcomeUnknown
	}
	return s.validateSchema(ctx, conn)
}

// Load 业务作用：只读查询单任务的进度，不建立表或授予推进权。
// 参数说明：
// - ctx：本次只读查询的完整期限。
// - taskID：当前命名空间内的稳定任务标识。
// 返回：校验通过的完整持久进度，任务不存在时返回 nil。
func (s *MySQLCheckpointStore) Load(ctx context.Context, taskID string) (*ReplayCheckpoint, error) {
	if !validReplayTask(taskID) {
		return nil, ErrCheckpointConfig
	}
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	conn, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	defer s.release(conn)
	if err := s.validateServer(ctx, conn); err != nil {
		return nil, err
	}
	if err := s.validateSchema(ctx, conn); err != nil {
		return nil, err
	}
	return s.read(ctx, conn, taskID)
}

// ready 业务作用：确保存储已经完成本地配置，并且当前调用仍允许取得会话。
// 参数说明：
// - ctx：本次操作上下文。
// 返回：存储与调用可进入原生操作时成功。
func (s *MySQLCheckpointStore) ready(ctx context.Context) error {
	if s == nil || s.db == nil || s.slots == nil {
		return ErrCheckpointConfig
	}
	if s.closed.Load() {
		return ErrCheckpointClosed
	}
	return checkpointContext(ctx)
}

// open 业务作用：在实际会话配额内借出一条明确的 MySQL 物理连接。
// 参数说明：
// - ctx：取得原生会话的期限。
// 返回：属于本次操作的专用会话。超过本地配额时立即拒绝。
func (s *MySQLCheckpointStore) open(ctx context.Context) (*sql.Conn, error) {
	select {
	case s.slots <- struct{}{}:
	default:
		return nil, ErrCheckpointCapacity
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		<-s.slots
		if wait := ctx.Err(); wait != nil {
			return nil, wait
		}
		if s.closed.Load() {
			return nil, ErrCheckpointClosed
		}
		return nil, ErrCheckpointIO
	}
	return conn, nil
}

// release 业务作用：归还原生连接后释放本次会话配额。
// 参数说明：
// - conn：此前由此存储实际借出的专用连接。
// 返回：无返回值。语句已退出后不再持有独占会话。
func (s *MySQLCheckpointStore) release(conn *sql.Conn) {
	_ = conn.Close()
	<-s.slots
}

// validateServer 业务作用：在真实专用会话上核对单主、默认库和持久日志配置。
// 参数说明：
// - ctx：该轮查询仍可使用的期限。
// - conn：此次操作固定的 MySQL 物理会话。
// 返回：MySQL 8 及以上的可写自动提交节点，且启用可确认的日志持久性时成功。
func (s *MySQLCheckpointStore) validateServer(ctx context.Context, conn *sql.Conn) error {
	const query = "SELECT DATABASE(), VERSION(), CAST(@@global.read_only AS SIGNED), CAST(@@global.super_read_only AS SIGNED), CAST(@@global.innodb_flush_log_at_trx_commit AS SIGNED), CAST(@@global.log_bin AS SIGNED), CAST(@@global.sync_binlog AS SIGNED), @@session.binlog_format, CAST(@@session.autocommit AS SIGNED)"
	var db sql.NullString
	var version, format string
	var readOnly, superReadOnly, flushLog, logBin, syncBinlog, autocommit int64
	if err := conn.QueryRowContext(ctx, query).Scan(&db, &version, &readOnly, &superReadOnly, &flushLog,
		&logBin, &syncBinlog, &format, &autocommit); err != nil {
		return mysqlCheckpointQueryError(ctx, err)
	}
	major, _, _ := strings.Cut(version, ".")
	release, err := strconv.Atoi(major)
	if !db.Valid || db.String != s.database || err != nil || release < 8 ||
		strings.Contains(strings.ToLower(version), "mariadb") || readOnly != 0 || superReadOnly != 0 ||
		flushLog != 1 || autocommit != 1 || logBin != 0 && (syncBinlog != 1 || format != "ROW") {
		// 可写角色或持久日志条件不足时不能用响应成功推导 checkpoint 已真实持久。
		return ErrCheckpointConfig
	}
	return nil
}

// validateSchema 业务作用：限制条件更新依赖的表引擎、原始列、精确主键及触发器。
// 参数说明：
// - ctx：全部元数据请求共用的期限。
// - conn：已核验身份的 MySQL 会话。
// 返回：固定表合同成立时成功，缺表或任何不兼容结构均拒绝。
func (s *MySQLCheckpointStore) validateSchema(ctx context.Context, conn *sql.Conn) error {
	var engine sql.NullString
	err := conn.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?",
		s.database, mysqlCheckpointTable).Scan(&engine)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (!engine.Valid || engine.String != "InnoDB") {
		return ErrCheckpointConfig
	}
	if err != nil {
		return mysqlCheckpointQueryError(ctx, err)
	}
	if err := s.validateColumns(ctx, conn); err != nil {
		return err
	}
	if err := s.validatePrimaryKey(ctx, conn); err != nil {
		return err
	}
	var triggers int64
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?",
		s.database, mysqlCheckpointTable).Scan(&triggers); err != nil {
		return mysqlCheckpointQueryError(ctx, err)
	}
	if triggers != 0 {
		return ErrCheckpointConfig
	}
	return nil
}

// validateColumns 业务作用：核对共享表的二进制键、整型序号及正文宽度。
// 参数说明：
// - ctx：本次元数据查询的期限。
// - conn：同一已验证 MySQL 会话。
// 返回：共享表列顺序、类型和写入约束精确一致时成功。
func (s *MySQLCheckpointStore) validateColumns(ctx context.Context, conn *sql.Conn) error {
	const query = "SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,EXTRA FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION"
	rows, err := conn.QueryContext(ctx, query, s.database, mysqlCheckpointTable)
	if err != nil {
		return mysqlCheckpointQueryError(ctx, err)
	}
	defer rows.Close()
	expected := [...][2]string{
		{"namespace", "varbinary(128)"},
		{"task_id", "varbinary(128)"},
		{"generation", "bigint"},
		{"revision", "bigint"},
		{"body", "mediumblob"},
	}
	count := 0
	for rows.Next() {
		var name, kind, nullable, extra string
		if err := rows.Scan(&name, &kind, &nullable, &extra); err != nil {
			return mysqlCheckpointQueryError(ctx, err)
		}
		if count >= len(expected) || expected[count] != [2]string{name, kind} || nullable != "NO" || extra != "" {
			return ErrCheckpointConfig
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return mysqlCheckpointQueryError(ctx, err)
	}
	if count != len(expected) {
		return ErrCheckpointConfig
	}
	return nil
}

// validatePrimaryKey 业务作用：保证按完整命名空间和任务标识定位唯一一行。
// 参数说明：
// - ctx：本次索引查询的期限。
// - conn：同一已验证 MySQL 会话。
// 返回：实际索引仅含两列精确主键时成功。
func (s *MySQLCheckpointStore) validatePrimaryKey(ctx context.Context, conn *sql.Conn) error {
	const query = "SELECT INDEX_NAME,COLUMN_NAME,SUB_PART FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY INDEX_NAME,SEQ_IN_INDEX"
	rows, err := conn.QueryContext(ctx, query, s.database, mysqlCheckpointTable)
	if err != nil {
		return mysqlCheckpointQueryError(ctx, err)
	}
	defer rows.Close()
	expected := [...]string{"namespace", "task_id"}
	count := 0
	for rows.Next() {
		var index, column string
		var length sql.NullInt64
		if err := rows.Scan(&index, &column, &length); err != nil {
			return mysqlCheckpointQueryError(ctx, err)
		}
		if count >= len(expected) || index != "PRIMARY" || column != expected[count] || length.Valid {
			return ErrCheckpointConfig
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return mysqlCheckpointQueryError(ctx, err)
	}
	if count != len(expected) {
		return ErrCheckpointConfig
	}
	return nil
}

// read 业务作用：在服务器端限制读取字节，并核对行信息与完整 checkpoint 归档。
// 参数说明：
// - ctx：当前原生查询的期限。
// - conn：已经确认物理 MySQL 身份的专用会话。
// - taskID：当前命名空间内的确切任务。
// 返回：原生持久快照或不存在。正文、任务、代次和更新序号任一不一致时拒绝。
func (s *MySQLCheckpointStore) read(ctx context.Context, conn *sql.Conn, taskID string) (*ReplayCheckpoint, error) {
	const query = "SELECT generation,revision,CAST(OCTET_LENGTH(body) AS UNSIGNED),CASE WHEN OCTET_LENGTH(body)<=? THEN body ELSE NULL END FROM nasa_kafka_checkpoint WHERE namespace=? AND task_id=?"
	var generation, revision int64
	var size uint64
	var body []byte
	err := conn.QueryRowContext(ctx, query, MaxReplayCheckpointBytes, []byte(s.namespace), []byte(taskID)).
		Scan(&generation, &revision, &size, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, mysqlCheckpointQueryError(ctx, err)
	}
	if generation <= 0 || revision < 0 || size == 0 || size > MaxReplayCheckpointBytes || uint64(len(body)) != size {
		return nil, ErrCheckpointCorrupt
	}
	checkpoint, err := DecodeReplayCheckpoint(body)
	if err != nil || checkpoint.TaskID != taskID || checkpoint.Generation != uint64(generation) ||
		checkpoint.Revision != uint64(revision) {
		return nil, ErrCheckpointCorrupt
	}
	return &checkpoint, nil
}

// mysqlCheckpointQueryError 业务作用：保留操作取消，并把驱动及数据库信息收敛到脱敏分类。
// 参数说明：
// - ctx：当前原生语句的上下文。
// - err：驱动或数据查询失败。
// 返回：准确的取消期限或固定存储 IO 错误。
func mysqlCheckpointQueryError(ctx context.Context, err error) error {
	if wait := ctx.Err(); wait != nil {
		return wait
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return ErrCheckpointIO
}
