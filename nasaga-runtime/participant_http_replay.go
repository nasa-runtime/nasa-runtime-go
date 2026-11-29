package nasaga_runtime

import (
	"context"
	"database/sql"
	"errors"

	"nasa/natx"
)

// ErrParticipantReplayStore 表示原共享重放账本无法确认配置或当前写入责任。
var ErrParticipantReplayStore = errors.New("nasaga: participant HTTP replay store unavailable")

const mysqlReplaySchema = `SELECT
    (SELECT COUNT(*) FROM information_schema.columns
     WHERE table_schema = DATABASE() AND table_name = 'nasa_saga_http_replay_claim' AND is_nullable = 'NO' AND (
         (column_name = 'producer' AND column_type = 'varchar(128)' AND collation_name = 'ascii_bin') OR
         (column_name = 'nonce' AND column_type = 'char(32)' AND collation_name = 'ascii_bin') OR
         (column_name = 'expires_at_ms' AND column_type = 'bigint') OR
         (column_name = 'claimed_at' AND column_type = 'timestamp(6)'))),
    (SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') FROM information_schema.statistics
     WHERE table_schema = DATABASE() AND table_name = 'nasa_saga_http_replay_claim' AND index_name = 'PRIMARY'),
    (SELECT COUNT(*) FROM information_schema.statistics
     WHERE table_schema = DATABASE() AND table_name = 'nasa_saga_http_replay_claim'
       AND index_name = 'idx_nasa_saga_http_replay_expiry' AND seq_in_index = 1 AND column_name = 'expires_at_ms'),
    (SELECT COUNT(*) FROM information_schema.tables
     WHERE table_schema = DATABASE() AND table_name = 'nasa_saga_http_replay_claim' AND engine = 'InnoDB')`

const postgreSQLReplaySchema = `SELECT
    (SELECT COUNT(*) FROM information_schema.columns
     WHERE table_schema = current_schema() AND table_name = 'nasa_saga_http_replay_claim' AND is_nullable = 'NO' AND (
         (column_name = 'producer' AND data_type = 'character varying' AND character_maximum_length = 128) OR
         (column_name = 'nonce' AND data_type = 'character' AND character_maximum_length = 32) OR
         (column_name = 'expires_at_ms' AND data_type = 'bigint') OR
         (column_name = 'claimed_at' AND data_type = 'timestamp with time zone'))),
    (SELECT string_agg(k.column_name::text, ',' ORDER BY k.ordinal_position)
     FROM information_schema.table_constraints t
     JOIN information_schema.key_column_usage k
       ON k.constraint_catalog = t.constraint_catalog AND k.constraint_schema = t.constraint_schema
       AND k.constraint_name = t.constraint_name AND k.table_name = t.table_name AND k.table_schema = t.table_schema
     WHERE t.table_schema = current_schema() AND t.table_name = 'nasa_saga_http_replay_claim'
       AND t.constraint_type = 'PRIMARY KEY' AND t.is_deferrable = 'NO'),
    (SELECT COUNT(*) FROM pg_indexes
     WHERE schemaname = current_schema() AND tablename = 'nasa_saga_http_replay_claim'
       AND indexname = 'idx_nasa_saga_http_replay_expiry' AND indexdef LIKE '% USING btree (expires_at_ms)'),
    (SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = current_schema() AND c.relname = 'nasa_saga_http_replay_claim'
       AND c.relkind = 'r' AND c.relpersistence = 'p')`

type participantReplaySQL struct {
	schema string
	prune  string
	claim  string
}

// ParticipantHTTPReplayStore 保有唯一命名 SQL 来源和跨副本 nonce 账本的写入合同。
type ParticipantHTTPReplayStore struct {
	source natx.Source
	sql    participantReplaySQL
}

// NewParticipantHTTPReplayStore 业务作用：把 Saga 参与方绑定到已初始化且具备原重放唯一索引的共享 SQL 源。
// 参数说明：
// - ctx：应用提供的初始化预算，不能携带业务事务或连接作用域。
// - source：实际参与副本共同使用的 MySQL 或 PostgreSQL 来源，由应用负责停机和关闭。
// 返回：完成结构复验的账本。缺表、驱动不支持、唯一键或过期索引不符时拒绝启用。
func NewParticipantHTTPReplayStore(ctx context.Context, source *natx.Source) (*ParticipantHTTPReplayStore, error) {
	if ctx == nil || source == nil {
		return nil, ErrParticipantReplayStore
	}
	store := &ParticipantHTTPReplayStore{source: *source}
	switch store.source.Identity().Driver {
	case "github.com/go-sql-driver/mysql.MySQLDriver":
		store.sql = participantReplaySQL{
			schema: mysqlReplaySchema,
			prune:  "DELETE FROM nasa_saga_http_replay_claim WHERE expires_at_ms < ? ORDER BY expires_at_ms LIMIT 256",
			claim:  "INSERT IGNORE INTO nasa_saga_http_replay_claim (producer, nonce, expires_at_ms) VALUES (?, ?, ?)",
		}
	case "github.com/lib/pq.Driver", "github.com/jackc/pgx/v5/stdlib.Driver":
		store.sql = participantReplaySQL{
			schema: postgreSQLReplaySchema,
			prune: `DELETE FROM nasa_saga_http_replay_claim WHERE ctid IN (
                SELECT ctid FROM nasa_saga_http_replay_claim WHERE expires_at_ms < $1 ORDER BY expires_at_ms LIMIT 256)`,
			claim: `INSERT INTO nasa_saga_http_replay_claim (producer, nonce, expires_at_ms)
                VALUES ($1, $2, $3) ON CONFLICT (producer, nonce) DO NOTHING`,
		}
	default:
		return nil, ErrParticipantReplayStore
	}
	err := store.runIndependent(ctx, func(ctx context.Context, conn natx.DBTX) error {
		var columns, expiryIndexes, durableTables int
		var primary sql.NullString
		err := conn.QueryRowContext(ctx, store.sql.schema).Scan(&columns, &primary, &expiryIndexes, &durableTables)
		if err != nil || columns != 4 || !primary.Valid || primary.String != "producer,nonce" || expiryIndexes != 1 || durableTables != 1 {
			// 唯一键和持久表必须先成立，否则两个副本可能都确认同一 nonce，或重启后失去原占用。
			return ErrParticipantReplayStore
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return store, nil
}

// runIndependent 业务作用：让 nonce 写入受本次独立事务裁决，避免在外层事务回滚后重新受理同一签名。
// 参数说明：
// - ctx：本次认证的取消和期限。
// - work：在原共享账本同一真实事务内完成的 SQL。
// 返回：原事务确认提交时成功；现有 SQL 作用域、来源失败或未知提交统一拒绝新业务授权。
func (s *ParticipantHTTPReplayStore) runIndependent(ctx context.Context, work func(context.Context, natx.DBTX) error) error {
	if _, err := natx.MandatoryConn(ctx); !errors.Is(err, natx.ErrNoTx) {
		// 已有事务的正常返回不证明写入已提交，不能拿它的结果授权外部业务。
		return ErrParticipantReplayStore
	}
	err := s.source.Run(ctx, func(txCtx context.Context) error {
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		return work(txCtx, conn)
	})
	if err != nil {
		return ErrParticipantReplayStore
	}
	return nil
}

// claim 业务作用：为已经验真的签名持久占用其 producer 和 nonce，整个合法窗口内只确认首次占用。
// 参数说明：
// - ctx：本次请求的总预算。
// - producer：已经由原始 HMAC 验真的逻辑发送者。
// - nonce：已通过规范编码复验的本次一次性身份。
// - now：开始认证时的非负 Unix 毫秒。
// - expiry：按签名本身时间计算的最后有效毫秒，包含该边界。
// 返回：首次占用且事务已明确提交时为真。重复为假，后端失败或提交未知返回错误。
func (s *ParticipantHTTPReplayStore) claim(ctx context.Context, producer, nonce string, now, expiry int64) (bool, error) {
	if err := s.runIndependent(ctx, func(ctx context.Context, conn natx.DBTX) error {
		// 先分开提交少量过期记录的清理，避免 MySQL 的范围锁影响并发副本取得唯一 nonce。
		// 严格小于闭区间终点才可删除，签名在最后一个有效毫秒内仍然受保护。
		_, err := conn.ExecContext(ctx, s.sql.prune, now)
		return err
	}); err != nil {
		return false, err
	}
	var inserted bool
	err := s.runIndependent(ctx, func(ctx context.Context, conn natx.DBTX) error {
		// 共享主键决定首次占用，只有原事务提交明确后才能向执行入口交付已验证身份。
		result, err := conn.ExecContext(ctx, s.sql.claim, producer, nonce, expiry)
		if err != nil {
			return err
		}
		rows, err := result.RowsAffected()
		if err != nil || rows < 0 || rows > 1 {
			return ErrParticipantReplayStore
		}
		inserted = rows == 1
		return nil
	})
	return err == nil && inserted, err
}
