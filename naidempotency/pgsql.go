package naidempotency

import (
	"context"
	"encoding/json"
	"errors"

	"nasa/natx"
)

var (
	ErrPostgreSQLBackend = errors.New("naidempotency: PostgreSQL operation unconfirmed")
	ErrPostgreSQLSchema  = errors.New("naidempotency: incompatible PostgreSQL schema")
	ErrPostgreSQLCorrupt = errors.New("naidempotency: corrupt PostgreSQL record")
)

type PostgreSQLConfig struct {
	Source           TransactionSource
	MaxOperations    int
	MaxResponseBytes int
	AllowedHeaders   []string
}

// PostgreSQLIdempotencyStore绑定固定事务来源和public协议表，不拥有池或后台任务。
type PostgreSQLIdempotencyStore struct {
	state *sqlStoreState
}

// NewPostgreSQLIdempotencyStore 业务作用：在接流前冻结事务域与响应策略，只读验证持久表和字节身份合同。
// 参数说明：
// - ctx：启动检查的原预算。
// - config：固定natx来源或受管SQL绑定、并行1至1024、正文0至1MiB以及显式header白名单。
// 返回：已核对public.idempotency_record_v2的store；非法配置、来源或schema拒绝，不隐式执行DDL或关闭借入池。
func NewPostgreSQLIdempotencyStore(ctx context.Context, config PostgreSQLConfig) (*PostgreSQLIdempotencyStore, error) {
	if ctx == nil || nilTransactionSource(config.Source) || config.MaxOperations < 1 || config.MaxOperations > 1024 || config.MaxResponseBytes < 0 || config.MaxResponseBytes > MaxBodyBytes {
		observeInvalidConfiguration()
		return nil, ErrInvalid
	}
	headers, err := freezeHeaders(config.AllowedHeaders)
	if err != nil {
		observeInvalidConfiguration()
		return nil, err
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver" {
		observeInvalidConfiguration()
		return nil, ErrInvalid
	}
	store := &PostgreSQLIdempotencyStore{state: &sqlStoreState{
		backend:   ErrPostgreSQLBackend,
		label:     "postgresql",
		source:    config.Source,
		identity:  identity,
		limit:     config.MaxOperations,
		bodyLimit: config.MaxResponseBytes,
		headers:   headers,
	}}
	if err := store.state.run(ctx, validatePostgreSQLSchema, nil); err != nil {
		return nil, err
	}
	observeValidConfiguration()
	idempotencyLogger.Info("PostgreSQL idempotency store prepared", "operation", "postgresql_prepared", "max_operations", config.MaxOperations)
	return store, nil
}

// Begin 业务作用：通过目标复合主键竞争首次执行，同指纹过期时原子更换租约并递增持久generation。
// 参数说明：
// - ctx：原同源事务或独立操作总期限。
// - key：非空UTF-8四段身份，分别最多128/190/190/190字节，不含NUL。
// - fingerprint：原请求等价类摘要。
// - lease：本次全新随机令牌。
// 返回：四种明确裁决；错误交付零裁决，未知提交或非目标约束均不能转为首次执行或自动重跑。
func (s *PostgreSQLIdempotencyStore) Begin(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (IdempotencyOutcome, error) {
	if s == nil || s.state == nil {
		return IdempotencyOutcome{}, ErrInvalid
	}
	var outcome IdempotencyOutcome
	err := s.state.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validPersistentKey(key); err != nil {
			return err
		}
		result, err := conn.ExecContext(txCtx, postgresInsert, key.Tenant, key.Subject, key.RouteID, key.ClientKey, fingerprint[:], lease[:])
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count == 1 {
			outcome.Kind = FirstExecution
			return nil
		}
		if count != 0 {
			return ErrPostgreSQLCorrupt
		}
		// 只有原指纹和有效在途记录才能接管；BIGINT溢出由数据库拒绝，不回绕generation。
		result, err = conn.ExecContext(txCtx, postgresTakeover, fingerprint[:], lease[:], key.Tenant, key.Subject, key.RouteID, key.ClientKey)
		if err != nil {
			return err
		}
		count, err = result.RowsAffected()
		if err != nil {
			return err
		}
		if count == 1 {
			outcome.Kind = FirstExecution
			return nil
		}
		if count != 0 {
			return ErrPostgreSQLCorrupt
		}
		outcome, err = s.state.existingPostgreSQL(txCtx, conn, key, fingerprint)
		return err
	}, func() {
		observeOutcome(&s.state.faults[3], outcome.Kind)
	})
	if err != nil {
		return IdempotencyOutcome{}, err
	}
	return outcome, nil
}

// Complete 业务作用：在原指纹、租约及在途态共同匹配时原子保存完成响应，与业务同事务进退。
// 参数说明：
// - ctx：原同源事务或独立操作期限。
// - key：原四段命名空间。
// - fingerprint：原请求摘要。
// - lease：原执行令牌。
// - response：受固定状态、正文和header白名单约束的响应。
// 返回：精确更新确认时true，其它所有权false；环境事务仍须外层提交，错误保留原裁决且不自动补偿。
func (s *PostgreSQLIdempotencyStore) Complete(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease, response StoredResponse) (bool, error) {
	if s == nil || s.state == nil {
		return false, ErrInvalid
	}
	owned := false
	err := s.state.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validPersistentKey(key); err != nil {
			return err
		}
		if _, err := responseSize(response, s.state.bodyLimit, s.state.headers); err != nil {
			return err
		}
		headers := response.Headers
		if headers == nil {
			headers = []StoredHeader{}
		}
		encoded, err := json.Marshal(headers)
		if err != nil {
			return err
		}
		body := response.Body
		if body == nil {
			body = []byte{}
		}
		result, err := conn.ExecContext(txCtx, postgresComplete, int(response.Status), body, encoded, key.Tenant, key.Subject, key.RouteID, key.ClientKey, fingerprint[:], lease[:])
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err == nil && (count < 0 || count > 1) {
			return ErrPostgreSQLCorrupt
		}
		owned = count == 1
		return err
	}, func() {
		observeOwnership(&s.state.faults[4], owned, "complete")
	})
	return owned && err == nil, err
}

// Abort 业务作用：仅删除仍属原指纹和原令牌的在途记录，不让旧owner删除接管者或完成证据。
// 参数说明：
// - ctx：原同源事务或独立操作期限。
// - key：原四段命名空间。
// - fingerprint：原请求摘要。
// - lease：原执行令牌。
// 返回：精确删除确认时true；false不是业务已结束的证明，实际副作用未收敛时不得释放占位。
func (s *PostgreSQLIdempotencyStore) Abort(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (bool, error) {
	if s == nil || s.state == nil {
		return false, ErrInvalid
	}
	owned := false
	err := s.state.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validPersistentKey(key); err != nil {
			return err
		}
		result, err := conn.ExecContext(txCtx, postgresAbort, key.Tenant, key.Subject, key.RouteID, key.ClientKey, fingerprint[:], lease[:])
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err == nil && (count < 0 || count > 1) {
			return ErrPostgreSQLCorrupt
		}
		owned = count == 1
		return err
	}, func() {
		observeOwnership(&s.state.faults[4], owned, "abort")
	})
	return owned && err == nil, err
}

// String 业务作用：避免默认格式化展开借入来源和连接材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s PostgreSQLIdempotencyStore) String() string {
	return "naidempotency.PostgreSQLIdempotencyStore"
}

// GoString 业务作用：保持详细诊断同样不展开私有来源。
// 参数说明: 无。
// 返回：固定安全摘要。
func (s PostgreSQLIdempotencyStore) GoString() string {
	return s.String()
}
