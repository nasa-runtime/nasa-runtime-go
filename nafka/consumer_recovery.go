package nafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

var ErrConsumerRecoveryExhausted = errors.New("Kafka consumer session recovery budget exhausted")

var errConsumerSessionTransient = errors.New("Kafka consumer session temporarily lost")

// ConsumerRecoveryConfig 约束消费组在滑动窗口内重建物理 Kafka 会话的次数和退避。
type ConsumerRecoveryConfig struct {
	InitialDelay time.Duration
	MaxDelay     time.Duration
	Window       time.Duration
	MaxRestarts  uint32
}

// runConsumerSessions 业务作用：在原消费 owner 内应用已接受的订阅或按预算接续瞬时会话故障。
// 参数说明: 无。
// 返回：永久失败或恢复耗尽时返回原分类；正常停止不创建后继会话。
func (s *consumerState) runConsumerSessions() error {
	var history []time.Time
	for {
		failure := s.pollConsumerSession()
		if !errors.Is(failure, errConsumerSessionTransient) && !errors.Is(failure, errConsumerSubscriptionsChanged) {
			return failure
		}
		if !s.retireConsumerSession() {
			return nil
		}
		s.drainConsumerSession()
		if s.ctx.Err() != nil || s.source.admission.Load() {
			return nil
		}
		if !s.hasPendingSubscription() {
			var allowed bool
			history, allowed = nextConsumerRecovery(history, time.Now(), s.recovery)
			if !allowed {
				return fmt.Errorf("%w: %w", ErrConsume, ErrConsumerRecoveryExhausted)
			}
			if !waitConsumerRecovery(s.ctx, consumerRecoveryDelay(s.recovery, len(history), s.config.Group)) {
				return nil
			}
		}
		if s.source.admission.Load() {
			return nil
		}
		s.mu.Lock()
		topics := s.subscriptions
		s.mu.Unlock()
		client, err := s.newConsumerClient(topics)
		if err != nil {
			return ErrConsume
		}
		s.mu.Lock()
		// 已等待原物理会话及业务回调退出。只有仍持有原组时才允许下一轮实际 poll。
		s.client = client
		s.retiring = false
		s.subscriptionPending = false
		admitted := !s.closing && !s.source.admission.Load()
		s.mu.Unlock()
		if !admitted {
			return nil
		}
	}
}

// retireConsumerSession 业务作用：在排干旧物理会话前同步撤销其分区权威，禁止撤销后的原回调再授权。
// 参数说明: 无。
// 返回：原组仍可接续时进入恢复态；停止或来源失权时直接采用正常关闭责任。
func (s *consumerState) retireConsumerSession() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return false
	}
	// 在持锁区撤销原文、待处理进度和旧分区权限，先于等待在途提交、死信或回调。
	s.recovering = true
	if s.retiring {
		s.notify()
	} else {
		s.retiring = true
		s.replaceAssignmentLocked(nil, groupGeneration{})
	}
	return true
}

// freezeConsumerRecovery 业务作用：冻结滑动预算和带退避的会话接续参数，限制长期故障占用的资源。
// 参数说明：
// - config：可以缺省的会话恢复策略。
// 返回：独立的有限策略；负值、倒置的退避和超限窗口或次数拒绝。
func freezeConsumerRecovery(config *ConsumerRecoveryConfig) (ConsumerRecoveryConfig, error) {
	if config == nil {
		return ConsumerRecoveryConfig{
			InitialDelay: 3 * time.Second,
			MaxDelay:     time.Minute,
			Window:       5 * time.Minute,
			MaxRestarts:  10,
		}, nil
	}
	frozen := *config
	if frozen.InitialDelay < time.Millisecond || frozen.MaxDelay < frozen.InitialDelay || frozen.MaxDelay > 24*time.Hour ||
		frozen.Window < time.Millisecond || frozen.Window > 24*time.Hour || frozen.MaxRestarts == 0 || frozen.MaxRestarts > 4096 {
		return ConsumerRecoveryConfig{}, ErrConfig
	}
	return frozen, nil
}

// transientConsumerSessionError 业务作用：只允许明确瞬时的 Kafka 或传输会话失败自动接续。
// 参数说明：
// - err：实际 SDK 消费错误和它保留的底层原因。
// 返回：有可信瞬时证据时为真；认证、权限、位点失效、配置及正文错误继续保护原组。
func transientConsumerSessionError(err error) bool {
	if errors.Is(err, kerr.CorruptMessage) {
		return false
	}
	if kerr.IsRetriable(err) {
		return true
	}
	var session *kgo.ErrGroupSession
	if !errors.As(err, &session) {
		return false
	}
	var network *net.OpError
	return errors.Is(session.Err, kerr.UnknownMemberID) || errors.Is(session.Err, kerr.IllegalGeneration) ||
		errors.Is(session.Err, io.EOF) || errors.Is(session.Err, io.ErrUnexpectedEOF) ||
		errors.Is(session.Err, context.DeadlineExceeded) ||
		errors.As(session.Err, &network) && network.Timeout()
}

// nextConsumerRecovery 业务作用：以同一组单调时钟回收过期次数，只在尚有额度时预留一次新会话。
// 参数说明：
// - history：原组已预留的真实接续时刻。
// - now：本次瞬时失败的单调时刻。
// - config：已经冻结的原滑动预算。
// 返回：更新后的有序记录；额度耗尽时不追加本次时刻。
func nextConsumerRecovery(history []time.Time, now time.Time, config ConsumerRecoveryConfig) ([]time.Time, bool) {
	first := 0
	for first < len(history) && now.Sub(history[first]) >= config.Window {
		first++
	}
	if first != 0 {
		history = history[:copy(history, history[first:])]
	}
	if len(history) >= int(config.MaxRestarts) {
		return history, false
	}
	return append(history, now), true
}

// consumerRecoveryDelay 业务作用：在指数退避基础上按原组名分散恢复时刻，避免同一 broker 被同时重连。
// 参数说明：
// - config：本组冻结的时间范围。
// - attempt：本窗口预留的恢复次数，从 1 开始。
// - group：实际组名，用于稳定分散等待时刻。
// 返回：先按上限截断基准毫秒，再叠加约正负十分之一的有界抖动。
func consumerRecoveryDelay(config ConsumerRecoveryConfig, attempt int, group string) time.Duration {
	base, limit := config.InitialDelay.Milliseconds(), config.MaxDelay.Milliseconds()
	for step := 1; step < attempt && base < limit; step++ {
		base = min(limit, 2*base)
	}
	seed := uint64(0xcbf29ce484222325)
	for index := range len(group) {
		seed = (seed ^ uint64(group[index])) * 0x100000001b3
	}
	spread := base / 5
	jitter := int64((seed + uint64(attempt)) % uint64(spread+1))
	return time.Duration(base-spread/2+jitter) * time.Millisecond
}

// waitConsumerRecovery 业务作用：让原组的停止意图打断重建退避，关闭期间不能再开启另一底层会话。
// 参数说明：
// - ctx：原业务 owner 的完整生命周期范围。
// - delay：本次已预留恢复的独立等待时间。
// 返回：退避真实完成且原 owner 仍有效时为真。
func waitConsumerRecovery(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}
