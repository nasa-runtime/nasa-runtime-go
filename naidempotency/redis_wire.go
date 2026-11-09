package naidempotency

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"strings"
	"unicode/utf8"
)

const redisRead = `local n = redis.call('STRLEN', KEYS[1])
if n > tonumber(ARGV[1]) then return {-1} end
local v = redis.call('GET', KEYS[1])
if not v then return {0} end
return {1, v}`

const redisComplete = `if redis.call('STRLEN', KEYS[1]) ~= 49 then return 0 end
local v = redis.call('GET', KEYS[1])
if not v or v ~= ARGV[1] then return 0 end
local fp = string.sub(v, 2, 33)
redis.call('SET', KEYS[1], string.char(1) .. fp .. ARGV[2], 'PX', ARGV[3])
return 1`

const redisAbort = `if redis.call('STRLEN', KEYS[1]) ~= 49 then return 0 end
local v = redis.call('GET', KEYS[1])
if not v or v ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])`

// RedisKey 业务作用：按共享完整身份生成原始Redis键，不套用客户端namespace或改变原文字节。
// 参数说明：
// - key：四段合法UTF-8身份，每段最多1024字节，空值和NUL保留。
// 返回：不含U+001F时为idem:与四段分隔组合；含分隔符时为idem:v2:加逐段u64大端长度定界SHA-256，非法输入拒绝。
func RedisKey(key IdempotencyKey) (string, error) {
	parts := []string{
		key.Tenant,
		key.Subject,
		key.RouteID,
		key.ClientKey,
	}
	legacy := true
	for _, part := range parts {
		if len(part) > MaxIdentityBytes || !utf8.ValidString(part) {
			return "", ErrInvalid
		}
		if strings.ContainsRune(part, '\x1f') {
			legacy = false
		}
	}
	if legacy {
		return "idem:" + strings.Join(parts, "\x1f"), nil
	}
	digest := sha256.New()
	var length [8]byte
	for _, part := range parts {
		binary.BigEndian.PutUint64(length[:], uint64(len(part)))
		digest.Write(length[:])
		digest.Write([]byte(part))
	}
	return "idem:v2:" + hex.EncodeToString(digest.Sum(nil)), nil
}

// encodeRedisInFlight 业务作用：固定状态、指纹和租约的完整比较值，防止只比较请求摘要而越权写入。
// 参数说明：
// - fingerprint：原请求等价类摘要。
// - lease：本次全新执行令牌。
// 返回：恰好49字节的0状态及原指纹、租约副本，不取得远端权威。
func encodeRedisInFlight(fingerprint RequestFingerprint, lease ExecutionLease) []byte {
	value := make([]byte, 49)
	copy(value[1:33], fingerprint[:])
	copy(value[33:], lease[:])
	return value
}

// encodeRedisResponse 业务作用：把已验证响应编码为共享小端状态、header JSON长度、JSON及原始正文后缀。
// 参数说明：
// - response：已满足当前重放策略的有限响应。
// 返回：独立后缀，不附加state或fingerprint；空header为[]，不把任意正文转为文本。
func encodeRedisResponse(response StoredResponse) ([]byte, error) {
	headers := response.Headers
	if headers == nil {
		headers = []StoredHeader{}
	}
	encoded, err := json.Marshal(headers)
	if err != nil {
		return nil, err
	}
	suffix := make([]byte, 6+len(encoded)+len(response.Body))
	binary.LittleEndian.PutUint16(suffix[:2], response.Status)
	binary.LittleEndian.PutUint32(suffix[2:6], uint32(len(encoded)))
	copy(suffix[6:], encoded)
	copy(suffix[6+len(encoded):], response.Body)
	return suffix, nil
}

// decodeRedisRecord 业务作用：在有界远端读取后验证共享二进制记录和当前响应策略，损坏不能授予首次执行。
// 参数说明：
// - record：已经限制总长的Redis原字节。
// - fingerprint：本次请求摘要。
// 返回：在途、重放或指纹冲突；任何未知状态、长度、header或正文偏差返回ErrRedisCorrupt。
func (s *redisState) decodeRedisRecord(record []byte, fingerprint RequestFingerprint) (IdempotencyOutcome, error) {
	if len(record) < 33 || record[0] != 0 && record[0] != 1 || record[0] == 0 && len(record) != 49 {
		return IdempotencyOutcome{}, ErrRedisCorrupt
	}
	var response StoredResponse
	if record[0] == 1 {
		if len(record) < 39 {
			return IdempotencyOutcome{}, ErrRedisCorrupt
		}
		headerBytes := uint64(binary.LittleEndian.Uint32(record[35:39]))
		if headerBytes > maxStoredHeadersJSON || headerBytes > uint64(len(record)-39) || uint64(len(record)-39)-headerBytes > uint64(s.bodyLimit) {
			return IdempotencyOutcome{}, ErrRedisCorrupt
		}
		headers, err := decodeStoredHeaders(string(record[39 : 39+int(headerBytes)]))
		if err != nil {
			return IdempotencyOutcome{}, ErrRedisCorrupt
		}
		response = StoredResponse{
			Status:  binary.LittleEndian.Uint16(record[33:35]),
			Headers: headers,
			Body:    append([]byte(nil), record[39+int(headerBytes):]...),
		}
		if _, err := responseSize(response, s.bodyLimit, s.headers); err != nil {
			return IdempotencyOutcome{}, ErrRedisCorrupt
		}
	}
	if string(record[1:33]) != string(fingerprint[:]) {
		return IdempotencyOutcome{Kind: FingerprintConflict}, nil
	}
	if record[0] == 0 {
		return IdempotencyOutcome{Kind: ConcurrentInFlight}, nil
	}
	return IdempotencyOutcome{
		Kind:     Replay,
		Response: response,
	}, nil
}
