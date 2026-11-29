package naweb

import (
	"context"
	"math"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	metrics "nasa/nametrics-core"
)

const (
	cryptoMetricRoutes   = "mapping_security_requests_total"
	cryptoMetricCrypto   = "mapping_crypto_requests_total"
	cryptoMetricReplay   = "mapping_crypto_replay_total"
	cryptoMetricDuration = "mapping_crypto_duration_seconds"
	modernCryptoProtocol = "modern-v2"
	legacyCryptoProtocol = "legacy-v1"
)

type cryptoMetricOutcome uint8

const (
	cryptoMetricSuccess cryptoMetricOutcome = iota
	cryptoMetricRejected
	cryptoMetricFailure
	cryptoMetricTimeout
	cryptoMetricOutcomeCount
)

type cryptoMetricReplayOutcome uint8

const (
	cryptoMetricFresh cryptoMetricReplayOutcome = iota
	cryptoMetricDuplicate
	cryptoMetricBackendFailure
	cryptoMetricReplayOutcomeCount
)

type cryptoMetricPhase uint8

const (
	cryptoMetricDecrypt cryptoMetricPhase = iota
	cryptoMetricHandler
	cryptoMetricEncrypt
	cryptoMetricTotal
	cryptoMetricPhaseCount
)

var cryptoMetricOutcomes = [...]string{"success", "rejected", "failure", "timeout"}
var cryptoMetricReplayOutcomes = [...]string{"fresh", "duplicate", "backend_failure"}
var cryptoMetricPhases = [...]string{"decrypt", "handler", "encrypt", "total"}
var cryptoMetricDirections = [...]string{"request", "response"}
var cryptoMetricBounds = [...]float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

type cryptoRouteMetrics struct {
	protocol  string
	request   bool
	response  bool
	results   [cryptoMetricOutcomeCount]atomic.Uint64
	crypto    [2][cryptoMetricOutcomeCount]atomic.Uint64
	replay    [cryptoMetricReplayOutcomeCount]atomic.Uint64
	durations [cryptoMetricPhaseCount]cryptoMetricHistogram
}

type cryptoMetricHistogram struct {
	mu        sync.Mutex
	buckets   [len(cryptoMetricBounds) + 1]uint64
	sumNanos  uint64
	count     uint64
	saturated bool
}

type cryptoMetricDeadlineKey struct{}

type cryptoMetricDeadline struct {
	expired bool
}

// wrap 业务作用：在原静态路由完成授权、协议及业务处理后记录最终结果和实际总耗时。
// 参数说明：
// - next：已由同一路由目录准备的授权及密码业务链。
// 返回：保留原 HTTP writer 能力并只使用静态标签的实际处理入口。
func (route *cryptoRouteMetrics) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		start := time.Now()
		response := middleware.NewWrapResponseWriter(writer, request.ProtoMajor)
		deadline := &cryptoMetricDeadline{}
		ctx := context.WithValue(request.Context(), cryptoMetricDeadlineKey{}, deadline)
		complete := false
		defer func() {
			outcome := cryptoMetricFailure
			if deadline.expired {
				outcome = cryptoMetricTimeout
			} else if complete {
				status := response.Status()
				switch {
				case status == 0 || (status >= 200 && status < 400):
					outcome = cryptoMetricSuccess
				case status >= 400 && status < 500:
					outcome = cryptoMetricRejected
				}
			}
			incrementAuthorization(&route.results[outcome])
			route.durations[cryptoMetricTotal].observe(time.Since(start))
		}()
		next.ServeHTTP(response, request.WithContext(ctx))
		complete = true
	})
}

// recordDirection 业务作用：记录已实际完成的请求或响应密码阶段及其单调耗时。
// 参数说明：
// - ctx：同一真实请求，供总阶段继承明确超时的事实。
// - phase：本次完成的 decrypt 或 encrypt 方向。
// - outcome：对应的固定阶段结果类别。
// - start：该方向进入处理时取得的单调时钟。
// 返回：同步写入原计数和直方图，不记录请求数据或改变 HTTP 响应。
func (route *cryptoRouteMetrics) recordDirection(ctx context.Context, phase cryptoMetricPhase, outcome cryptoMetricOutcome, start time.Time) {
	direction := 0
	if phase == cryptoMetricEncrypt {
		direction = 1
	}
	if outcome == cryptoMetricTimeout {
		markCryptoMetricTimeout(ctx)
	}
	incrementAuthorization(&route.crypto[direction][outcome])
	route.durations[phase].observe(time.Since(start))
}

// markCryptoMetricTimeout 记录本次已证实的密码期限届满。
//
// 业务作用：即使超时发生在密码方向启动前，总请求也能报告同一真实结局。
// 参数说明:
//   - ctx：本次 HTTP 原统计上下文或其派生上下文。
//
// 返回：在原请求调用栈中记录超时角色，独立采集出口无需复查请求。
func markCryptoMetricTimeout(ctx context.Context) {
	if deadline, found := ctx.Value(cryptoMetricDeadlineKey{}).(*cryptoMetricDeadline); found {
		deadline.expired = true
	}
}

// observe 业务作用：把一次实际耗时计入对应互斥桶并保持快照数目一致。
// 参数说明：
// - elapsed：同一阶段的单调耗时。
// 返回：更新原桶、总数和纳秒和，长期上溢饱和且保留可导出的形状。
func (histogram *cryptoMetricHistogram) observe(elapsed time.Duration) {
	seconds := elapsed.Seconds()
	bucket := sort.Search(len(cryptoMetricBounds), func(index int) bool {
		return seconds <= cryptoMetricBounds[index]
	})
	histogram.mu.Lock()
	defer histogram.mu.Unlock()
	if histogram.count == math.MaxUint64 {
		histogram.saturated = true
		return
	}
	histogram.count++
	histogram.buckets[bucket]++
	nanos := uint64(elapsed.Nanoseconds())
	if nanos > math.MaxUint64-histogram.sumNanos {
		histogram.saturated = true
		histogram.sumNanos = math.MaxUint64
	} else {
		histogram.sumNanos += nanos
	}
}

// snapshot 业务作用：从同一次锁定读取完整分桶、总次数和耗时和，保证 Prometheus 累计一致。
// 参数说明: 无。
// 返回：独立非累计桶及总和；没有实际观测时返回空指针。
func (histogram *cryptoMetricHistogram) snapshot() *metrics.HistogramValue {
	histogram.mu.Lock()
	defer histogram.mu.Unlock()
	if histogram.count == 0 {
		return nil
	}
	buckets := histogram.buckets
	return &metrics.HistogramValue{
		Bounds:    cryptoMetricBounds[:],
		Buckets:   buckets[:],
		Sum:       float64(histogram.sumNanos) / float64(time.Second),
		Count:     histogram.count,
		Saturated: histogram.saturated,
	}
}
