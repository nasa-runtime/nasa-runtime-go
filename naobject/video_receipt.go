package naobject

import "fmt"

// VideoObjectState 表示视频主对象或单帧的当前发布证据。
type VideoObjectState string

const (
	// VideoObjectPending 表示本次尚未发送该对象的发布动作。
	VideoObjectPending VideoObjectState = "pending"
	// VideoObjectUnknown 表示已进入发布，最终确认仍需查询原目标。
	VideoObjectUnknown VideoObjectState = "unknown"
	// VideoObjectConfirmed 表示已收到该对象的发布确认。
	VideoObjectConfirmed VideoObjectState = "confirmed"
)

// VideoObjectReceipt 记录一份视频或派生对象的预定路径与发布证据。
type VideoObjectReceipt struct {
	Path  string
	State VideoObjectState
}

// VideoCompletionError 保留已写入和仍待确认的对象，调用者可通过 errors.As 读取。
// Frames 按原请求顺序记录。CleanupPending 表示原分片或登记仍有清理责任。
type VideoCompletionError struct {
	Main           VideoObjectReceipt
	Frames         []VideoObjectReceipt
	CleanupPending bool
	Cause          error
}

// Error 业务作用：向调用方报告视频完成失败，保留独立的对象结果供结构化处理。
// 参数说明: 无。
// 返回：失败原因的摘要，路径和逐帧状态可从结构字段读取。
func (e *VideoCompletionError) Error() string {
	return fmt.Sprintf("视频处理未完整确认: %v", e.Cause)
}

// Unwrap 业务作用：允许调用方沿错误链检查原超时、进程或存储原因。
// 参数说明: 无。
// 返回：阻止该次视频完整确认的原错误。
func (e *VideoCompletionError) Unwrap() error {
	return e.Cause
}

// newVideoCompletion 业务作用：先固定主对象和每个帧的目标位置，供失败后按原位置核对。
// 参数说明：
// - mainPath：计划发布的原视频路径。
// - frames：已经验证的业务帧顺序及各自编码。
// - framePath：按同一发布目标生成单帧路径的函数。
// 返回：尚未执行任何发布的完整结果，后续只更新对应对象的证据。
func newVideoCompletion(mainPath string, frames []VideoFrame, framePath func(*VideoFrame) string) *VideoCompletionError {
	result := &VideoCompletionError{
		Main: VideoObjectReceipt{
			Path:  mainPath,
			State: VideoObjectPending,
		},
		Frames: make([]VideoObjectReceipt, len(frames)),
	}
	for i := range frames {
		result.Frames[i] = VideoObjectReceipt{
			Path:  framePath(&frames[i]),
			State: VideoObjectPending,
		}
	}
	return result
}
