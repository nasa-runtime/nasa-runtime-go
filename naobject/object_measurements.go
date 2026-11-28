package naobject

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

type objectOperation uint8
type objectOutcome uint8

const (
	objectPut objectOperation = iota
	objectGet
	objectHead
	objectDelete
	objectOperationCount
	objectBucketProbe = objectOperationCount
)

const (
	objectSuccess objectOutcome = iota
	objectNotFound
	objectTooLarge
	objectAlreadyExists
	objectRejected
	objectTransport
	objectRemoteStatus
	objectInvalidResponse
	objectChecksum
	objectCancelled
	objectOutcomeCount
)

var objectOperations = [objectOperationCount]string{"put", "get", "head", "delete"}
var objectOutcomes = [objectOutcomeCount]string{
	objectSuccess:         "success",
	objectNotFound:        "not_found",
	objectTooLarge:        "too_large",
	objectAlreadyExists:   "already_exists",
	objectRejected:        "rejected",
	objectTransport:       "transport",
	objectRemoteStatus:    "remote_status",
	objectInvalidResponse: "invalid_response",
	objectChecksum:        "checksum",
	objectCancelled:       "cancelled",
}

var objectDurationBounds = [...]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// ObjectRequestCount 保存固定对象动作和结局的累计次数。
type ObjectRequestCount struct {
	Operation string
	Outcome   string
	Requests  uint64
}

// ObjectDurationSample 保存完整返回动作的时延，末桶接收超过最后明确边界的值。
type ObjectDurationSample struct {
	Operation  string
	Buckets    []uint64
	SumSeconds float64
	Count      uint64
}

// ObjectStoreSnapshot 保存独立对象池的累计事实，不含认证、目标或对象身份。
type ObjectStoreSnapshot struct {
	Requests        []ObjectRequestCount
	Durations       []ObjectDurationSample
	UploadedBytes   uint64
	DownloadedBytes uint64
}

type objectOperationMetrics struct {
	requests [objectOutcomeCount]uint64
	buckets  [len(objectDurationBounds) + 1]uint64
	seconds  float64
}

type objectMetricValues struct {
	operations [objectOperationCount]objectOperationMetrics
	uploaded   uint64
	downloaded uint64
}

type objectMeasurements struct {
	mu     sync.Mutex
	values objectMetricValues
}

// classifyObjectOutcome 业务作用：以有限结局记录调用效果，远端状态码和对象身份不进入指标。
// 参数说明：
// - ctx：调用方原预算，区别主动取消与连接池内部超时。
// - err：操作和真实响应关闭完成后返回的原错误。
// 返回：固定结局。调用方取消只在该错误实际源于其原预算时成立。
func classifyObjectOutcome(ctx context.Context, err error) objectOutcome {
	if err == nil {
		return objectSuccess
	}
	var status ObjectStatusError
	switch {
	case ctx != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return objectCancelled
	case errors.Is(err, ErrObjectNotFound):
		return objectNotFound
	case errors.Is(err, ErrObjectTooLarge):
		return objectTooLarge
	case errors.Is(err, ErrObjectAlreadyExists):
		return objectAlreadyExists
	case errors.Is(err, ErrObjectTransport):
		return objectTransport
	case errors.As(err, &status):
		return objectRemoteStatus
	case errors.Is(err, ErrObjectResponse):
		return objectInvalidResponse
	case errors.Is(err, ErrObjectChecksum), errors.Is(err, ErrObjectNoChecksum):
		return objectChecksum
	default:
		return objectRejected
	}
}

// record 业务作用：同时发布结局、完整响应耗时和成功传输字节，使并发抓取能读到一致的累计事实。
// 参数说明：
// - operation：本次已开始的固定对象动作。
// - outcome：本次原调用的封闭结局。
// - elapsed：从调用进入到实际正文处理完成的单调耗时。
// - size：成功上传或下载的完整对象字节数。
// 返回：无。取消只累加次数，已完整返回的拒绝或失败仍进入时延分布。
func (m *objectMeasurements) record(operation objectOperation, outcome objectOutcome, elapsed time.Duration, size uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	values := &m.values.operations[operation]
	values.requests[outcome] = addObjectCount(values.requests[outcome], 1)
	if outcome == objectCancelled {
		// 调用方主动结束没有完整业务结局，保留其发生次数并避免影响完整响应的分位数。
		return
	}
	seconds := elapsed.Seconds()
	bucket := len(objectDurationBounds)
	for index, bound := range objectDurationBounds {
		if seconds <= bound {
			bucket = index
			break
		}
	}
	values.buckets[bucket] = addObjectCount(values.buckets[bucket], 1)
	values.seconds += seconds
	if outcome == objectSuccess {
		switch operation {
		case objectPut:
			m.values.uploaded = addObjectCount(m.values.uploaded, size)
		case objectGet:
			m.values.downloaded = addObjectCount(m.values.downloaded, size)
		}
	}
}

// addObjectCount 业务作用：在单池和聚合两处维持累计值单调。
// 参数说明：
// - total：已有累计值。
// - value：本次补充的累计量。
// 返回：可表示的累计值，超过 uint64 范围时保持其最大值。
func addObjectCount(total, value uint64) uint64 {
	return total + min(value, math.MaxUint64-total)
}

// objectBucketCount 业务作用：由同一份非累计桶事实导出总次数，避免并发发布不一致的直方图。
// 参数说明：
// - buckets：同一动作的所有有限桶及末桶。
// 返回：桶计数的饱和总和。
func objectBucketCount(buckets []uint64) uint64 {
	var count uint64
	for _, value := range buckets {
		count = addObjectCount(count, value)
	}
	return count
}

// objectMetricValues 业务作用：读取原对象池全部累计事实的同一时刻副本。
// 参数说明: 无。
// 返回：可独立使用的固定数组，原池关闭后仍可读取，未构造实例返回零值。
func (s *S3ObjectStore) objectMetricValues() objectMetricValues {
	if s == nil || s.state == nil {
		return objectMetricValues{}
	}
	m := &s.state.measurements
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.values
}

// MetricsSnapshot 业务作用：向业务交付本对象池实际观测到的结局、字节和完整时延。
// 参数说明: 无。
// 返回：独立的累计快照，只发布非零的结局组合和有完整响应的时延分布。读后不清零。
func (s *S3ObjectStore) MetricsSnapshot() ObjectStoreSnapshot {
	values := s.objectMetricValues()
	snapshot := ObjectStoreSnapshot{
		UploadedBytes:   values.uploaded,
		DownloadedBytes: values.downloaded,
	}
	for operation, observations := range values.operations {
		for outcome, count := range observations.requests {
			if count != 0 {
				snapshot.Requests = append(snapshot.Requests, ObjectRequestCount{
					Operation: objectOperations[operation],
					Outcome:   objectOutcomes[outcome],
					Requests:  count,
				})
			}
		}
		if count := objectBucketCount(observations.buckets[:]); count != 0 {
			snapshot.Durations = append(snapshot.Durations, ObjectDurationSample{
				Operation:  objectOperations[operation],
				Buckets:    observations.buckets[:],
				SumSeconds: observations.seconds,
				Count:      count,
			})
		}
	}
	return snapshot
}
