package nadis

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

// NonceCounterProfile 确定 Redis 账本布局标记的持久编码。
type NonceCounterProfile uint8

const (
	// NonceLegacyV1 使用 Java 和 Rust LegacyV1 共同读取的布局标记。
	NonceLegacyV1 NonceCounterProfile = iota + 1
	// NonceRustV2 使用 RustV2 的标记和前缀校验。
	NonceRustV2
)

// NonceTTLMode 确定 nonce 凭证的过期布局。
type NonceTTLMode string

const (
	NonceTTLAuto   NonceTTLMode = "AUTO"
	NonceTTLField  NonceTTLMode = "HASH_FIELD"
	NonceTTLBucket NonceTTLMode = "HASH_BUCKET"
)

// NonceCounterConfig 配置一个逻辑 Redis 数据源的共享账本，必须与其它写入方一致。
type NonceCounterConfig struct {
	Profile        NonceCounterProfile
	LedgerPrefix   string
	LayoutMarkerID string
	NonceTTLMillis int64
	TTLMode        NonceTTLMode
	BucketSpanMS   uint64
	LedgerShards   uint32
}

// DefaultNonceCounterConfig 业务作用：提供使用 Java 与 Rust 共享账本的默认配置。
// 参数说明：无。
// 返回：7 天窗口、1 天桶、256 个账本分片以及自动过期布局。
func DefaultNonceCounterConfig() NonceCounterConfig {
	return NonceCounterConfig{
		Profile:        NonceLegacyV1,
		LedgerPrefix:   "rpidem",
		LayoutMarkerID: "primary",
		NonceTTLMillis: 604800000,
		TTLMode:        NonceTTLAuto,
		BucketSpanMS:   86400000,
		LedgerShards:   256,
	}
}

// NonceCounter 是已与 Redis 核对并冻结布局的并发安全计数入口。
type NonceCounter struct {
	client  redis.UniversalClient
	config  NonceCounterConfig
	mode    NonceTTLMode
	buckets int
}

// PrepareNonceCounter 业务作用：在接受计数前用共享 marker 冻结账本，避免同一 nonce 分别结算。
// 参数说明：
//   - ctx：布局校验和写入标记的调用期限。
//   - client：计数和账本所在的逻辑 Redis 数据源。
//   - config：与其它节点一致的协议、布局标记和过期参数。
//
// 返回：已校验的计数入口；参数、布局或能力冲突时拒绝，期间只可能写布局 marker。
func PrepareNonceCounter(ctx context.Context, client redis.UniversalClient, config NonceCounterConfig) (*NonceCounter, error) {
	config.LedgerPrefix = strings.TrimSpace(config.LedgerPrefix)
	config.LayoutMarkerID = strings.TrimSpace(config.LayoutMarkerID)
	// 接口可能保留具体客户端类型而指针为空。读取 marker 前必须拒绝缺席的 Redis 来源。
	if ctx == nil || client == nil || (reflect.ValueOf(client).Kind() == reflect.Pointer && reflect.ValueOf(client).IsNil()) {
		return nil, newErr(KindConfig, "nonce 账本缺少上下文或 Redis 来源")
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	counter := &NonceCounter{
		client:  client,
		config:  config,
		buckets: int(uint64(config.NonceTTLMillis-1)/config.BucketSpanMS) + 2,
	}
	markerKey, markerPrefix := config.marker()
	read := func() (string, error) {
		return client.Get(ctx, markerKey).Result()
	}
	marker, err := read()
	if errors.Is(err, redis.Nil) {
		mode := config.TTLMode
		if mode == NonceTTLAuto {
			supported, err := nonceFieldTTLAvailable(ctx, client)
			if err != nil {
				return nil, err
			}
			mode = NonceTTLBucket
			if supported {
				mode = NonceTTLField
			}
		}
		if mode == NonceTTLField && config.TTLMode == NonceTTLField {
			supported, err := nonceFieldTTLAvailable(ctx, client)
			if err != nil {
				return nil, err
			}
			if !supported {
				return nil, newErr(KindConfig, "HASH_FIELD 要求每个 Redis 主节点支持 HPEXPIRE")
			}
		}
		proposal := fmt.Sprintf("%s%s|%d|%d|%d", markerPrefix, mode, config.NonceTTLMillis, config.BucketSpanMS, config.LedgerShards)
		// 建标竞争以及可能已写入的 SET 回执中断都以实际共享 marker 为准。
		_, setErr := client.SetNX(ctx, markerKey, proposal, 0).Result()
		marker, err = read()
		if err != nil {
			return nil, wrapRedis(errors.Join(setErr, err), "无法确认共享 nonce 账本标记")
		}
	}
	if err != nil {
		return nil, wrapRedis(err, "无法读取共享 nonce 账本标记")
	}
	counter.mode, err = config.readMode(marker, markerPrefix)
	if err != nil {
		return nil, err
	}
	if counter.mode == NonceTTLField {
		supported, err := nonceFieldTTLAvailable(ctx, client)
		if err != nil {
			return nil, err
		}
		if !supported {
			return nil, newErr(KindConfig, "HASH_FIELD 要求每个 Redis 主节点支持 HPEXPIRE")
		}
	}
	return counter, nil
}

// validate 业务作用：在读取布局之前拒绝无法共享或无法有界派生的配置。
// 参数说明：无。
// 返回：合法配置返回 nil，非法前缀、窗口、模式及分片返回配置错误。
func (c NonceCounterConfig) validate() error {
	if c.Profile != NonceLegacyV1 && c.Profile != NonceRustV2 ||
		c.Profile == NonceLegacyV1 && c.LedgerPrefix != "rpidem" ||
		len(c.LedgerPrefix) == 0 || len(c.LedgerPrefix) > 128 ||
		strings.ContainsFunc(c.LedgerPrefix, func(ch rune) bool {
			return !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || strings.ContainsRune("._:-", ch))
		}) ||
		len(c.LayoutMarkerID) == 0 || len(c.LayoutMarkerID) > 128 || !utf8.ValidString(c.LayoutMarkerID) ||
		c.NonceTTLMillis <= 0 || c.BucketSpanMS == 0 ||
		c.LedgerShards == 0 || c.LedgerShards > 4096 || c.LedgerShards&(c.LedgerShards-1) != 0 ||
		c.TTLMode != NonceTTLAuto && c.TTLMode != NonceTTLField && c.TTLMode != NonceTTLBucket ||
		uint64(c.NonceTTLMillis-1)/c.BucketSpanMS > 510 {
		return newErr(KindConfig, "nonce 账本布局配置无效")
	}
	return nil
}

// marker 业务作用：取得兼容端共用的布局协调键和标记前缀。
// 参数说明：无。
// 返回：所选协议的持久键及模式之前的标记文本。
func (c NonceCounterConfig) marker() (string, string) {
	if c.Profile == NonceRustV2 {
		return "nasa:idempotent-counter:layout:" + c.LayoutMarkerID, "2|" + c.LedgerPrefix + "|record-sha256-v1|"
	}
	return "rpidem:layout:" + c.LayoutMarkerID, "1|"
}

// readMode 业务作用：校验已有节点确认的共享布局及全部固定参数。
// 参数说明：
//   - marker：从 Redis 读取的原标记。
//   - prefix：本地协议约定的标记前缀。
//
// 返回：完整匹配时返回已解析模式；任何冲突返回布局标记错误。
func (c NonceCounterConfig) readMode(marker, prefix string) (NonceTTLMode, error) {
	suffix, ok := strings.CutPrefix(marker, prefix)
	parts := strings.Split(suffix, "|")
	if ok && len(parts) == 4 {
		mode := NonceTTLMode(parts[0])
		ttl, e1 := strconv.ParseInt(parts[1], 10, 64)
		span, e2 := strconv.ParseUint(parts[2], 10, 64)
		shards, e3 := strconv.ParseUint(parts[3], 10, 32)
		if (mode == NonceTTLField || mode == NonceTTLBucket) && (c.TTLMode == NonceTTLAuto || mode == c.TTLMode) &&
			e1 == nil && e2 == nil && e3 == nil &&
			ttl == c.NonceTTLMillis && span == c.BucketSpanMS && uint32(shards) == c.LedgerShards {
			return mode, nil
		}
	}
	return "", newErr(KindProtocolMarker, "共享 nonce 账本标记与配置冲突")
}

// nonceFieldTTLAvailable 业务作用：确认当前拓扑全部 Redis 主节点提供字段过期命令。
// 参数说明：
//   - ctx：能力读取的调用期限。
//   - client：计数使用的原 Redis 来源。
//
// 返回：所有主节点支持时返回 true；明确不支持时返回 false；拓扑或回执不完整返回错误。
func nonceFieldTTLAvailable(ctx context.Context, client redis.UniversalClient) (bool, error) {
	var checked, unsupported atomic.Int32
	probe := func(ctx context.Context, node *redis.Client) error {
		reply, err := node.Do(ctx, "COMMAND", "INFO", "HPEXPIRE").Result()
		// 部分 Redis 兼容服务用顶层 nil 表示这个唯一请求的命令缺席。
		if errors.Is(err, redis.Nil) {
			checked.Add(1)
			unsupported.Add(1)
			return nil
		}
		if err != nil {
			return wrapRedis(err, "无法确认 Redis 字段过期能力")
		}
		items, ok := reply.([]any)
		if !ok || len(items) != 1 {
			return newErr(KindProtocolMarker, "Redis 字段过期能力回执不完整")
		}
		if items[0] == nil {
			unsupported.Add(1)
		} else {
			fields, ok := items[0].([]any)
			if !ok || len(fields) == 0 || fields[0] != "hpexpire" {
				return newErr(KindProtocolMarker, "Redis 字段过期命令定义无法确认")
			}
		}
		checked.Add(1)
		return nil
	}
	var err error
	switch source := client.(type) {
	case *redis.ClusterClient:
		err = source.ForEachMaster(ctx, probe)
	case *redis.Client:
		err = probe(ctx, source)
	default:
		return false, newErr(KindConfig, "字段过期模式需要可枚举主节点的 Redis 来源")
	}
	if err != nil {
		return false, err
	}
	if checked.Load() == 0 {
		return false, newErr(KindProtocolMarker, "没有确认任何 Redis 主节点")
	}
	return unsupported.Load() == 0, nil
}
