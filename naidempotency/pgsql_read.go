package naidempotency

import (
	"context"
	"database/sql"
	"errors"

	"nasa/natx"
)

// existingPostgreSQL 业务作用：在同一事务中当前锁定读既有记录，先验证持久代际与有界响应，再交付裁决。
// 参数说明：
// - ctx：原事务预算。
// - conn：固定来源的事务连接。
// - key：完整原始命名空间。
// - fingerprint：本次请求摘要。
// 返回：重放、在途或指纹冲突；行并发消失仍保守在途，非法代际、状态、令牌长度或响应拒绝，不授予首次执行。
func (s *sqlStoreState) existingPostgreSQL(ctx context.Context, conn natx.DBTX, key IdempotencyKey, fingerprint RequestFingerprint) (IdempotencyOutcome, error) {
	var state, generation, leaseBytes int64
	var existing []byte
	var status, bodyBytes, headerBytes sql.NullInt64
	var body, headers sql.NullString
	err := conn.QueryRowContext(ctx, postgresExisting, s.bodyLimit, maxStoredHeadersJSON, key.Tenant, key.Subject, key.RouteID, key.ClientKey).Scan(&state, &existing, &generation, &leaseBytes, &status, &bodyBytes, &headerBytes, &body, &headers)
	if errors.Is(err, sql.ErrNoRows) {
		return IdempotencyOutcome{Kind: ConcurrentInFlight}, nil
	}
	if err != nil {
		return IdempotencyOutcome{}, err
	}
	if len(existing) != len(fingerprint) || generation <= 0 || leaseBytes != 16 || state != 0 && state != 1 {
		return IdempotencyOutcome{}, ErrPostgreSQLCorrupt
	}
	if string(existing) != string(fingerprint[:]) {
		return IdempotencyOutcome{Kind: FingerprintConflict}, nil
	}
	if state == 0 {
		return IdempotencyOutcome{Kind: ConcurrentInFlight}, nil
	}
	// 先限制数据库返回字节并要求非NULL，再按当前策略解码，避免损坏记录扩大内存或重新放行。
	if !status.Valid || status.Int64 < 200 || status.Int64 > 599 || !bodyBytes.Valid || bodyBytes.Int64 < 0 || bodyBytes.Int64 > int64(s.bodyLimit) || !headerBytes.Valid || headerBytes.Int64 < 0 || headerBytes.Int64 > maxStoredHeadersJSON || !body.Valid || !headers.Valid {
		return IdempotencyOutcome{}, ErrPostgreSQLCorrupt
	}
	parsed, err := decodeStoredHeaders(headers.String)
	if err != nil {
		return IdempotencyOutcome{}, ErrPostgreSQLCorrupt
	}
	response := StoredResponse{
		Status:  uint16(status.Int64),
		Body:    []byte(body.String),
		Headers: parsed,
	}
	if _, err := responseSize(response, s.bodyLimit, s.headers); err != nil {
		return IdempotencyOutcome{}, ErrPostgreSQLCorrupt
	}
	return IdempotencyOutcome{
		Kind:     Replay,
		Response: response,
	}, nil
}
