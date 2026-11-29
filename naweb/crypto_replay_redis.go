package naweb

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisModernCryptoReplayGuard 借用连接，允许多个副本在同一 Redis 主来源上共享原子占位。
type RedisModernCryptoReplayGuard struct {
	client *redis.Client
	prefix string
}

// NewRedisModernCryptoReplayGuard 业务作用：绑定明确的 Redis 来源和稳定重放域。
// 参数说明：
// - client：具备正 I/O 期限、开启 context 期限且关闭自动重试的宿主客户端。
// - namespace：应用配置的稳定 ASCII 域，同一服务的全部副本须一致。
// 返回：借用原客户端的存储，非法配置拒绝；此时尚未确认 Redis 可执行占位。
func NewRedisModernCryptoReplayGuard(client *redis.Client, namespace string) (guard *RedisModernCryptoReplayGuard, err error) {
	if client == nil || !validModernCryptoKeyID(namespace) {
		return nil, ErrModernCryptoConfig
	}
	defer func() {
		if recover() != nil {
			guard, err = nil, ErrModernCryptoConfig
		}
	}()
	options := client.Options()
	if options == nil || options.MaxRetries != 0 || !options.ContextTimeoutEnabled || options.DialTimeout <= 0 || options.ReadTimeout <= 0 || options.WriteTimeout <= 0 {
		return nil, ErrModernCryptoConfig
	}
	return &RedisModernCryptoReplayGuard{
		client: client,
		prefix: "nasa:web:replay:" + namespace + ":",
	}, nil
}

// Reserve 业务作用：在指定 Redis 主来源原子登记已认证请求，保留首次设置的 TTL。
// 参数说明：
// - ctx：原 Redis 操作的截止上下文。
// - key：由 AEAD 认证后的租户、密钥域、kid 和请求标识。
// - ttl：所需保留时间，上限为 365 天，向上取整到毫秒。
// 返回：收到明确首次确认才返回 true；已存在返回 false；连接或回包不明返回受控错误。
func (guard *RedisModernCryptoReplayGuard) Reserve(ctx context.Context, key ModernCryptoReplayKey, ttl time.Duration) (bool, error) {
	if guard == nil || guard.client == nil || ctx == nil || !key.valid() || ttl <= 0 || ttl > maxModernCryptoReplayTTL {
		return false, ErrModernCryptoConfig
	}
	identity := make([]byte, 0, 6+len(key.TenantScope)+len(key.KeyScope)+len(key.KeyID)+len(key.RequestID))
	for _, part := range [...]string{key.TenantScope, key.KeyScope, key.KeyID} {
		identity = binary.BigEndian.AppendUint16(identity, uint16(len(part)))
		identity = append(identity, part...)
	}
	identity = append(identity, key.RequestID[:]...)
	digest := sha256.Sum256(identity)
	return guard.set(ctx, guard.prefix+"request:"+hex.EncodeToString(digest[:]), ttl)
}

// Readiness 业务作用：以独立短期探测键确认 Redis 具备实际 NX 与 TTL 写权限。
// 参数说明：
// - ctx：本次探测的上下文。
// 返回：实际命令被确认才返回成功，探测键自行到期且从不占用业务请求域。
func (guard *RedisModernCryptoReplayGuard) Readiness(ctx context.Context) error {
	if guard == nil || guard.client == nil || ctx == nil {
		return ErrModernCryptoConfig
	}
	var probe [16]byte
	if _, err := rand.Read(probe[:]); err != nil {
		return ErrModernCryptoReplayBackend
	}
	accepted, err := guard.set(ctx, guard.prefix+"probe:"+hex.EncodeToString(probe[:]), time.Second)
	if err != nil || !accepted {
		return ErrModernCryptoReplayBackend
	}
	return nil
}

// set 业务作用：单次 Redis 命令一并决定首次资格和原占位的过期时间。
// 参数说明：
// - ctx：提交命令前后的有效上下文。
// - key：由占位域或短期探测域构成的受控 Redis 键。
// - ttl：已经校验或固定的正有效期。
// 返回：成功写入、明确已存在或受控错误；结果未知时不撤销原占位也不自动重发。
func (guard *RedisModernCryptoReplayGuard) set(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// NX 和 PX 必须随同一次写入提交，防止已占位却没有期限或替换仍有效的原请求。
	millis := int64((ttl-1)/time.Millisecond) + 1
	result, err := guard.client.Do(ctx, "SET", key, "1", "NX", "PX", millis).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil || result != "OK" || ctx.Err() != nil {
		return false, ErrModernCryptoReplayBackend
	}
	return true, nil
}
