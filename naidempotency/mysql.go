package naidempotency

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	mysqldriver "github.com/go-sql-driver/mysql"
	"nasa/nalog"
	"nasa/natx"
)

var (
	ErrMySQLBackend = errors.New("naidempotency: MySQL operation unconfirmed")
	ErrMySQLSchema  = errors.New("naidempotency: incompatible MySQL schema")
	ErrMySQLCorrupt = errors.New("naidempotency: corrupt MySQL record")
)

// TransactionSource必须由固定代际的natx来源实现，不能按名称动态切换连接池。
type TransactionSource interface {
	// Run 业务作用：使用同源REQUIRED事务，内层失败撤销外层提交资格。
	// 参数说明：
	// - ctx：同源事务或原操作预算。
	// - action：同步完成全部子操作的闭包。
	// 返回：原事务裁决，外层nil只表示提交得到确认。
	Run(ctx context.Context, action func(context.Context) error) error
	// Conn 业务作用：取得当前固定来源的事务连接，不得回退为独立autocommit。
	// 参数说明：
	// - ctx：原Run交付的事务context。
	// 返回：活跃同源DBTX，来源或寿命不符时拒绝。
	Conn(ctx context.Context) (natx.DBTX, error)
	// Identity 业务作用：描述已冻结的来源代际，供启动绑定复验。
	// 参数说明: 无。
	// 返回：不可变来源身份；名称本身不是连接权限。
	Identity() natx.SourceIdentity
}

type MySQLConfig struct {
	Source           TransactionSource
	MaxOperations    int
	MaxResponseBytes int
	AllowedHeaders   []string
}

// MySQLIdempotencyStore借用固定SQL来源；值复制共享操作预算，不接管池或创建后台任务。
type MySQLIdempotencyStore struct {
	state *mysqlState
}

type mysqlState struct {
	source    TransactionSource
	identity  natx.SourceIdentity
	limit     int
	bodyLimit int
	headers   map[string]struct{}
	active    atomic.Int64
	faults    [5]nalog.EventGate
}

type mysqlFailure struct {
	kind  error
	cause error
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
	store := &MySQLIdempotencyStore{state: &mysqlState{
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

// nilTransactionSource 业务作用：在调用来源方法前拒绝接口中的类型化nil，不取得虚假的来源身份。
// 参数说明：
// - source：宿主借入的事务来源。
// 返回：空接口或可空动态值为nil时true。
func nilTransactionSource(source TransactionSource) bool {
	if source == nil {
		return true
	}
	value := reflect.ValueOf(source)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// validMySQLKey 业务作用：在持久写入前确认四段身份满足现有跨语言字节边界，禁止截断或字符替换。
// 参数说明：
// - key：原始租户、主体、路由与客户端key。
// 返回：非空、合法UTF-8、无NUL且分别不超过128/190/190/190字节时nil；不trim或规范化。
func validMySQLKey(key IdempotencyKey) error {
	for _, item := range []struct {
		value string
		max   int
	}{
		{
			value: key.Tenant,
			max:   128,
		},
		{
			value: key.Subject,
			max:   190,
		},
		{
			value: key.RouteID,
			max:   190,
		},
		{
			value: key.ClientKey,
			max:   190,
		},
	} {
		if item.value == "" || len(item.value) > item.max || strings.ContainsRune(item.value, 0) || !utf8.ValidString(item.value) {
			return ErrInvalid
		}
	}
	return nil
}

// reject 业务作用：拒绝发送前也撤销已有事务的提交资格，避免宿主忽略存储失败后提交业务事实。
// 参数说明：
// - ctx：可能带已有事务的原context。
// - cause：固定参数、容量或来源拒绝原因。
// 返回：无事务时原错误；存在事务时仅标记其rollback-only，不取得池或执行SQL。
func (s *mysqlState) reject(ctx context.Context, cause error) error {
	if ctx != nil {
		if _, err := natx.MandatoryConn(ctx); err == nil {
			// 来源退役也不能让已有业务事务忽略错误后提交；只撤销提交权，不借用其它来源。
			return natx.Run(ctx, func(context.Context) error {
				return cause
			})
		}
	}
	return cause
}

// run 业务作用：以有限实际操作额度在同源事务内执行，外层调用只在提交确认后交付业务裁决。
// 参数说明：
// - ctx：原操作或环境事务context。
// - action：包含全部SQL、行关闭及有界响应解码的同步动作。
// - completed：提交或同源内层成功后观察固定业务裁决的内部动作，可为nil。
// 返回：错误保留原提交或回滚证据但默认脱敏；观察和实际事务退出后才归还额度。
func (s *mysqlState) run(ctx context.Context, action func(context.Context, natx.DBTX) error, completed func()) (err error) {
	err = ErrMySQLBackend
	accepted := false
	defer func() {
		if accepted {
			// 实际观察退出前保留额度，日志异常也经defer归还，不创建替代执行者。
			defer s.active.Add(-1)
		}
		s.observe(ctx, err)
		if err == nil && completed != nil {
			completed()
		}
	}()
	if ctx == nil {
		return ErrInvalid
	}
	if s.source.Identity() != s.identity {
		return s.reject(ctx, ErrInvalid)
	}
	for {
		active := s.active.Load()
		if active >= int64(s.limit) {
			return s.reject(ctx, ErrCapacity)
		}
		if s.active.CompareAndSwap(active, active+1) {
			accepted = true
			break
		}
	}
	err = s.source.Run(ctx, func(txCtx context.Context) error {
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		return action(txCtx, conn)
	})
	if err != nil {
		return &mysqlFailure{
			kind:  ErrMySQLBackend,
			cause: s.reject(ctx, err),
		}
	}
	return nil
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
		if err := validMySQLKey(key); err != nil {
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
		if err := validMySQLKey(key); err != nil {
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
		if err := validMySQLKey(key); err != nil {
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

// Error 业务作用：固定输出失败分类，不展开SQL或驱动连接材料。
// 参数说明: 无。
// 返回：安全摘要；原提交与回滚证据仅经Unwrap读取。
func (e *mysqlFailure) Error() string {
	return e.kind.Error()
}

// Unwrap 业务作用：保留授权调用方识别原事务裁决的能力。
// 参数说明: 无。
// 返回：原错误链，宿主自行决定是否允许对外输出。
func (e *mysqlFailure) Unwrap() error {
	return e.cause
}

// Is 业务作用：使固定后端分类和原提交未知证据可分别匹配。
// 参数说明：
// - target：调用者匹配的固定错误。
// 返回：当前固定分类相同时true，原原因继续由errors.Is沿Unwrap检查。
func (e *mysqlFailure) Is(target error) bool {
	return target == e.kind
}

// GoString 业务作用：避免详细格式化展开私有驱动错误。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e *mysqlFailure) GoString() string {
	return e.Error()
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
