package kafka

import (
	"context"
	"errors"
	"time"

	"nasa/nafka"
)

const contractObservationFailureLimit = 3

type runtimeContractAudit struct {
	checkedAt           time.Time
	lastError           error
	observationFailures int
}

// monitorContract 业务作用：只读复验已运行的真实 Kafka 主题，持续约束双平面的业务准入。
// 参数说明: 无。
// 返回：无返回值。等待周期后执行一轮有界复核，关闭可打断原生观测，线程纳入运行体排干。
func (r *Runtime) monitorContract() {
	defer r.work.Done()
	ticker := time.NewTicker(r.config.ContractCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
		}
		ctx, cancel := context.WithTimeout(r.ctx, r.config.ContractTimeout)
		err := r.contract.Audit(ctx, r.admin, r.limits)
		cancel()
		if !r.recordContractCheck(err) {
			return
		}
	}
}

// recordContractCheck 业务作用：按当前真实观测发布主题状态，并在同一生命周期内决定是否撤销准入。
// 参数说明：
// - err：一轮真实只读检查得到的契约或观测错误，成功为空。
// 返回：运行体仍需后续复核时为 true。确定漂移或连续观测失败达到三次时开始受管关停。
func (r *Runtime) recordContractCheck(err error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != RuntimeRunning {
		// 正常排干取消了在途调用，晚到观测不能改写退出原因或重新开放状态。
		return false
	}
	r.audit.checkedAt = time.Now()
	r.audit.lastError = err
	if err == nil {
		r.audit.observationFailures = 0
		return true
	}
	if !errors.Is(err, nafka.ErrTopicContract) {
		r.audit.observationFailures++
		if r.audit.observationFailures < contractObservationFailureLimit {
			return true
		}
	}
	// 已证明的漂移无需再次观测；连续失去证据也不能持续承担跨节点收发责任。
	r.stopLocked(err)
	return false
}
