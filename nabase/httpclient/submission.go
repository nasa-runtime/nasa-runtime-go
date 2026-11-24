package httpclient

import (
	"errors"
	"net/http"
	"sync"
)

type transportResult struct {
	response *http.Response
	err      error
}

type transportSubmission struct {
	mu        sync.Mutex
	open      bool
	submitted bool
	duplicate bool
	done      chan transportResult
}

// roundTrip 业务作用：为受管发现提供短同步提交边界，把已受理传输的真实返回与正文责任交还原调用。
// 参数说明：
// - request：已经冻结目标及正文、带总期限的物理请求。
// - target：本次选定实例及来源；强制外部与普通直连不查询准入接口。
// - received：在本栈等待真实传输退出后登记响应Body所有权，发现回调异常退出时仍必须交接。
// 返回：原始响应和传输错误；拒绝且未提交返回ErrAdmission，提交后来源报错同时保留ErrTransport，不宣称未发送。
func (s *clientState) roundTrip(request *http.Request, target *resolvedTarget, received func(*http.Response)) (response *http.Response, err error) {
	source, guarded := s.discovery.(AdmissionDiscovery)
	if target.observed == nil && (!target.internal || !guarded) {
		response, err = s.transport.RoundTrip(request)
		received(response)
		return response, err
	}
	submission := &transportSubmission{
		open: true,
		done: make(chan transportResult, 1),
	}
	finished := false
	defer func() {
		// 先封闭回调权限，异步迟到调用不能再启动传输或向已经退出的作用域交付资源。
		submission.mu.Lock()
		submission.open = false
		committed, duplicate := submission.submitted, submission.duplicate
		submission.mu.Unlock()
		if !committed {
			// 尚未移交正文，来源panic或Goexit也必须解除自己的内存读取责任。
			if request.Body != nil {
				_ = request.Body.Close()
			}
			if finished {
				err = newCallError(ErrAdmission, errors.Join(err, request.Context().Err()))
			}
			return
		}
		// 提交即交接到有限工作域；发现回调取消、报错或异常都不能跳过真实RoundTrip返回及其Body。
		result := <-submission.done
		response = result.response
		received(response)
		if finished {
			if err != nil || duplicate {
				err = newCallError(ErrTransport, errors.Join(ErrAdmission, err, result.err, request.Context().Err()))
			} else {
				err = result.err
			}
		}
	}()
	submit := func() error {
		submission.mu.Lock()
		defer submission.mu.Unlock()
		if !submission.open {
			return ErrAdmission
		}
		if submission.submitted {
			submission.duplicate = true
			return ErrAdmission
		}
		if cause := request.Context().Err(); cause != nil {
			return newCallError(ErrContext, cause)
		}
		// 资格保护区只交接一次有界任务，不持发现锁等待网络；后续撤权不抹去这个已提交事实。
		submission.submitted = true
		go s.runSubmitted(request, submission.done)
		return nil
	}
	if scope := target.observed; scope != nil {
		err = scope.watch.SubmitIfCurrent(request.Context(), scope.candidate, scope.strict, submit)
	} else {
		err = source.SubmitIfCurrent(request.Context(), target.service, target.instance, submit)
	}
	finished = true
	return response, err
}

// runSubmitted 业务作用：承担一次已经通过发现门禁的同步传输，异常退出也必须向原调用交回实际完成信号。
// 参数说明：
// - request：只移交一次的物理请求，正文由传输按RoundTripper合同关闭。
// - done：容量为一且只有原调用读取的结果通道。
// 返回：传输真实退出后交付一次响应及错误；panic或Goexit转为固定未知传输结局，不展开异常材料。
func (s *clientState) runSubmitted(request *http.Request, done chan<- transportResult) {
	result := transportResult{}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result.err = ErrTransport
			if request.Body != nil {
				_ = request.Body.Close()
			}
		}
		done <- result
	}()
	result.response, result.err = s.transport.RoundTrip(request)
	completed = true
}
