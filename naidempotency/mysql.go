package naidempotency

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
	"nasa/natx"
)

var (
	ErrMySQLBackend = errors.New("naidempotency: MySQL operation unconfirmed")
	ErrMySQLSchema  = errors.New("naidempotency: incompatible MySQL schema")
	ErrMySQLCorrupt = errors.New("naidempotency: corrupt MySQL record")
)

type MySQLConfig struct {
	Source           TransactionSource
	MaxOperations    int
	MaxResponseBytes int
	AllowedHeaders   []string
}

// MySQLIdempotencyStore借用固定SQL来源；值复制共享操作预算，不接管池或创建后台任务。
type MySQLIdempotencyStore struct {
	state *sqlStoreState
}

// NewMySQLIdempotencyStore 业务作用：在业务执行前冻结命名SQL来源，并只读验证字节精确的持久表合同。
// 参数说明：
// - ctx：启动检查预算，不得作为后续业务的后台context。
// - config：固定natx来源或napp的SQLTransactionBinding、并行1至1024、正文0至1MiB及显式header白名单。
// 返回：已验证schema的轻量store；配置、来源或表结构不符时拒绝，不执行DDL或关闭借入来源。
func NewMySQLIdempotencyStore(ctx context.Context, config MySQLConfig) (*MySQLIdempotencyStore, error) {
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
	if identity.Generation == 0 || identity.Driver != "github.com/go-sql-driver/mysql.MySQLDriver" {
		observeInvalidConfiguration()
		return nil, ErrInvalid
	}
	store := &MySQLIdempotencyStore{state: &sqlStoreState{
		backend:   ErrMySQLBackend,
		label:     "mysql",
		source:    config.Source,
		identity:  identity,
		limit:     config.MaxOperations,
		bodyLimit: config.MaxResponseBytes,
		headers:   headers,
	}}
	if err := store.state.run(ctx, validateMySQLSchema, nil); err != nil {
		return nil, err
	}
	observeValidConfiguration()
	idempotencyLogger.Info("MySQL idempotency store prepared", "operation", "mysql_prepared", "max_operations", config.MaxOperations)
	return store, nil
}

// Begin 业务作用：竞争复合主键，在同指纹的过期在途记录上原子接管，再裁决现有状态。
// 参数说明：
// - ctx：原业务事务或本次总期限。
// - key：四段精确身份，须满足MySQL公共字节边界。
// - fingerprint：确定性请求等价类摘要。
// - lease：本次全新随机令牌，不能与旧占位重用。
// 返回：提交确认或同源内层成功后的四种裁决；错误交付零裁决，未知提交不能直接重执行业务。
func (s *MySQLIdempotencyStore) Begin(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (IdempotencyOutcome, error) {
	if s == nil || s.state == nil {
		return IdempotencyOutcome{}, ErrInvalid
	}
	var outcome IdempotencyOutcome
	err := s.state.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validPersistentKey(key); err != nil {
			return err
		}
		_, err := conn.ExecContext(txCtx, mysqlInsert, key.Tenant, key.Subject, key.RouteID, key.ClientKey, fingerprint[:], lease[:])
		if err == nil {
			outcome.Kind = FirstExecution
			return nil
		}
		if !isMySQLPrimaryConflict(err) {
			return err
		}
		// 只有同指纹、在途且DB时钟已过期的行可接管，不能因TTL到达而改写请求等价类。
		result, err := conn.ExecContext(txCtx, mysqlTakeover, fingerprint[:], lease[:], key.Tenant, key.Subject, key.RouteID, key.ClientKey, fingerprint[:])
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
			return ErrMySQLCorrupt
		}
		outcome, err = s.state.existing(txCtx, conn, key, fingerprint)
		return err
	}, func() {
		observeOutcome(&s.state.faults[3], outcome.Kind)
	})
	if err != nil {
		return IdempotencyOutcome{}, err
	}
	return outcome, nil
}

// Complete 业务作用：在原指纹、租约和在途态共同匹配时持久发布响应，与环境业务事务同进退。
// 参数说明：
// - ctx：原同源事务context或独立操作期限。
// - key：原精确命名空间。
// - fingerprint：原请求摘要。
// - lease：原执行令牌。
// - response：满足固定大小、状态及header白名单的响应。
// 返回：true仅表示当前操作已确认更新；环境事务仍须外层提交，错误不能解释为业务未执行。
func (s *MySQLIdempotencyStore) Complete(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease, response StoredResponse) (bool, error) {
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
		result, err := conn.ExecContext(txCtx, mysqlComplete, response.Status, body, encoded, key.Tenant, key.Subject, key.RouteID, key.ClientKey, fingerprint[:], lease[:])
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		owned = count == 1
		if err == nil && count > 1 {
			return ErrMySQLCorrupt
		}
		return err
	}, func() {
		observeOwnership(&s.state.faults[4], owned, "complete")
	})
	return owned && err == nil, err
}

// Abort 业务作用：只删除仍匹配原指纹和租约的在途记录，不清除完成或新所有者的证据。
// 参数说明：
// - ctx：原同源事务或独立操作预算。
// - key：原命名空间。
// - fingerprint：原请求摘要。
// - lease：原执行令牌。
// 返回：精确删除确认时true，非本记录false；业务仍可能迟到时宿主不得据取消调用本方法。
func (s *MySQLIdempotencyStore) Abort(ctx context.Context, key IdempotencyKey, fingerprint RequestFingerprint, lease ExecutionLease) (bool, error) {
	if s == nil || s.state == nil {
		return false, ErrInvalid
	}
	owned := false
	err := s.state.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validPersistentKey(key); err != nil {
			return err
		}
		result, err := conn.ExecContext(txCtx, mysqlAbort, key.Tenant, key.Subject, key.RouteID, key.ClientKey, fingerprint[:], lease[:])
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		owned = count == 1
		if err == nil && count > 1 {
			return ErrMySQLCorrupt
		}
		return err
	}, func() {
		observeOwnership(&s.state.faults[4], owned, "abort")
	})
	return owned && err == nil, err
}

// isMySQLPrimaryConflict 业务作用：只把MySQL明确报告的目标复合主键冲突当成幂等竞争。
// 参数说明：
// - err：INSERT返回的原驱动错误，不能靠任意Error文本模拟结构化错误号。
// 返回：1062且末尾索引为PRIMARY或本表PRIMARY时true，其它约束、错误或格式均拒绝。
func isMySQLPrimaryConflict(err error) bool {
	var mysqlErr *mysqldriver.MySQLError
	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1062 {
		return false
	}
	_, suffix, found := strings.Cut(mysqlErr.Message, " for key ")
	if !found {
		return false
	}
	if index := strings.LastIndex(mysqlErr.Message, " for key "); index >= 0 {
		suffix = mysqlErr.Message[index+len(" for key "):]
	}
	suffix = strings.TrimSuffix(suffix, ".")
	return suffix == "'PRIMARY'" || suffix == "`PRIMARY`" || suffix == "'idempotency_record_v2.PRIMARY'" || suffix == "`idempotency_record_v2.PRIMARY`"
}

// String 业务作用：避免诊断展开来源实现或header策略。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MySQLIdempotencyStore) String() string {
	return "naidempotency.MySQLIdempotencyStore"
}

// GoString 业务作用：保持详细格式化不展开借入来源。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MySQLIdempotencyStore) GoString() string {
	return s.String()
}
