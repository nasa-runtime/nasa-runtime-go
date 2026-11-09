package naidempotency

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"nasa/natx"
)

// existing 业务作用：使用当前锁定读裁决主键竞争，限制数据库返回正文与header并拒绝损坏完成态。
// 参数说明：
// - ctx：原事务预算。
// - conn：同一事务连接。
// - key：精确原始命名空间。
// - fingerprint：本次请求摘要。
// 返回：重放、在途或冲突；行并发消失仍保守在途，未知状态及非法响应拒绝，不授予首次执行。
func (s *mysqlState) existing(ctx context.Context, conn natx.DBTX, key IdempotencyKey, fingerprint RequestFingerprint) (IdempotencyOutcome, error) {
	var state int
	var existing []byte
	var status, bodyBytes, headerBytes sql.NullInt64
	var body, headers sql.NullString
	err := conn.QueryRowContext(ctx, mysqlExisting, s.bodyLimit, maxStoredHeadersJSON, key.Tenant, key.Subject, key.RouteID, key.ClientKey).Scan(&state, &existing, &status, &bodyBytes, &headerBytes, &body, &headers)
	if errors.Is(err, sql.ErrNoRows) {
		return IdempotencyOutcome{Kind: ConcurrentInFlight}, nil
	}
	if err != nil {
		return IdempotencyOutcome{}, err
	}
	if len(existing) != len(fingerprint) || state != 0 && state != 1 {
		return IdempotencyOutcome{}, ErrMySQLCorrupt
	}
	if string(existing) != string(fingerprint[:]) {
		return IdempotencyOutcome{Kind: FingerprintConflict}, nil
	}
	if state == 0 {
		return IdempotencyOutcome{Kind: ConcurrentInFlight}, nil
	}
	// 先验证DB长度与非NULL证据，再构造有界副本；损坏记录不能降级成首次执行。
	if !status.Valid || status.Int64 < 200 || status.Int64 > 599 || !bodyBytes.Valid || bodyBytes.Int64 < 0 || bodyBytes.Int64 > int64(s.bodyLimit) || !headerBytes.Valid || headerBytes.Int64 < 0 || headerBytes.Int64 > maxStoredHeadersJSON || !body.Valid || !headers.Valid {
		return IdempotencyOutcome{}, ErrMySQLCorrupt
	}
	parsed, err := decodeMySQLHeaders(headers.String)
	if err != nil {
		return IdempotencyOutcome{}, err
	}
	response := StoredResponse{
		Status:  uint16(status.Int64),
		Body:    []byte(body.String),
		Headers: parsed,
	}
	if _, err := responseSize(response, s.bodyLimit, s.headers); err != nil {
		return IdempotencyOutcome{}, ErrMySQLCorrupt
	}
	return IdempotencyOutcome{
		Kind:     Replay,
		Response: response,
	}, nil
}

// decodeMySQLHeaders 业务作用：按共享name/value数组格式有界解码，拒绝重复字段、未知字段或尾随文档。
// 参数说明：
// - encoded：已经受数据库返回字节上限约束的JSON。
// 返回：最多32项完整header，损坏返回固定ErrMySQLCorrupt，不回显原文。
func decodeMySQLHeaders(encoded string) ([]StoredHeader, error) {
	decoder := json.NewDecoder(strings.NewReader(encoded))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('[') {
		return nil, ErrMySQLCorrupt
	}
	result := make([]StoredHeader, 0)
	for decoder.More() {
		if len(result) >= MaxHeaders {
			return nil, ErrMySQLCorrupt
		}
		token, err = decoder.Token()
		if err != nil || token != json.Delim('{') {
			return nil, ErrMySQLCorrupt
		}
		var header StoredHeader
		seenName, seenValue := false, false
		for decoder.More() {
			field, err := decoder.Token()
			if err != nil {
				return nil, ErrMySQLCorrupt
			}
			switch field {
			case "name":
				var name *string
				if seenName || decoder.Decode(&name) != nil || name == nil {
					return nil, ErrMySQLCorrupt
				}
				header.Name = *name
				seenName = true
			case "value":
				var value *string
				if seenValue || decoder.Decode(&value) != nil || value == nil {
					return nil, ErrMySQLCorrupt
				}
				header.Value = *value
				seenValue = true
			default:
				return nil, ErrMySQLCorrupt
			}
		}
		token, err = decoder.Token()
		if err != nil || token != json.Delim('}') || !seenName || !seenValue {
			return nil, ErrMySQLCorrupt
		}
		result = append(result, header)
	}
	token, err = decoder.Token()
	if err != nil || token != json.Delim(']') || decoder.Decode(new(any)) != io.EOF {
		return nil, ErrMySQLCorrupt
	}
	return result, nil
}
