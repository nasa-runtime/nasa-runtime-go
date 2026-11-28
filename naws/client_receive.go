package naws

import (
	"errors"
	"io"
	"net"

	proto "nasa/naws-proto"
)

const maxPendingClientEvents = 64

// readClientFrames 业务作用：持续从同一物理套接字读取完整线协议帧，并让宿主开放能独立唤醒事件分发。
// 参数说明：
// - connection：当前唯一认证会话及实际读侧缓冲。
// - frames：以同步交接为界的帧流，没有另外积累待处理正文的队列。
// 返回：收到关停信号或真实网络读取停止后关闭帧流。
func (c *Client) readClientFrames(connection *clientConnection, frames chan<- Frame) {
	defer close(frames)
	codec := NewFrameCodec(c.maxFrame)
	for {
		frame, err := codec.ReadFrame(connection.reader)
		if err != nil {
			failure := ClientFailureRead
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				failure = ClientFailureDisconnected
			}
			c.failClientConnection(connection, failure)
			return
		}
		select {
		case frames <- frame:
		case <-connection.done:
			return
		}
	}
}

// dispatchClientFrames 业务作用：使认证后的控制帧继续有效，并在宿主开放前限制、保序持有业务帧。
// 参数说明：
// - run：拥有共享激活屏障和退出责任的客户端代次。
// - connection：提供当前协议响应和退出证据的原物理会话。
// - frames：原认证会话的实际帧流。
// 返回：停止、断线、控制协议错误或早到消息超过预算时结束当前会话。
func (c *Client) dispatchClientFrames(run *clientRun, connection *clientConnection, frames <-chan Frame) {
	activation := run.activation
	var pending []*proto.Message
	remaining := c.maxFrame
	refreshActivation := func() bool {
		select {
		case _, open := <-activation:
			if open {
				// 通知只接受关闭事实，单条通道消息不能授权会话提前交付。
				break
			}
			// 宿主开放后先交付早到事件，再开始当前新帧，避免激活交界改变顺序。
			activation = nil
			for _, message := range pending {
				if run.ctx.Err() != nil || !c.connected.Load() {
					// 会话在挂起期间失权后，不能借后续宿主激活交付该会话的暂存业务。
					return false
				}
				c.dispatch(message)
			}
			pending = nil
		default:
		}
		return run.ctx.Err() == nil
	}
	for refreshActivation() {
		select {
		case <-run.ctx.Done():
			return
		case <-activation:
			continue
		case frame, ok := <-frames:
			if !ok || !refreshActivation() {
				return
			}
			switch frame.Typ {
			case FrameEvent, FrameBroadcast:
				mode, ok := proto.ModeFromOrdinal(frame.Mode)
				if !ok {
					continue
				}
				message := &proto.Message{}
				if err := message.Decode(mode, frame.Payload); err != nil {
					continue
				}
				if activation != nil && !refreshActivation() {
					return
				}
				if activation == nil {
					c.dispatch(message)
					continue
				}
				if len(pending) == maxPendingClientEvents || len(frame.Payload) > remaining {
					// 保留本次有限接收额度，满额后关闭连接，不能靠无限缓冲或抢先业务回调消解压力。
					c.failClientConnection(connection, ClientFailureCapacity)
					return
				}
				remaining -= len(frame.Payload)
				pending = append(pending, message)
			case FramePong:
				if frame.Mode != wireModeVarint || len(frame.Payload) != 0 {
					c.failClientConnection(connection, ClientFailureProtocol)
					return
				}
				c.observeClientPong(connection)
			case FrameClose:
				c.failClientConnection(connection, ClientFailureDisconnected)
				return
			}
		}
	}
}

// clientMessageMaterialFits 业务作用：先核对业务已有字节，避免为确定不能发送的消息构造更大的编码副本。
// 参数说明：
// - message：发送调用方已经持有的完整消息材料。
// - limit：当前连接允许的单帧预算。
// 返回：原材料仍可能符合预算时为 true，最终帧大小还须按实际编码核对。
func clientMessageMaterialFits(message *proto.Message, limit int) bool {
	remaining := limit - len(message.Payload)
	if remaining < 0 {
		return false
	}
	for _, value := range []*string{message.FromUID, message.FromClient, message.Group} {
		if value != nil {
			if len(*value) > remaining {
				return false
			}
			remaining -= len(*value)
		}
	}
	for _, group := range [][]*string{message.Events, message.Routers, message.UIDs, message.Excludes} {
		if len(group) > remaining {
			return false
		}
		remaining -= len(group)
		for _, value := range group {
			if value != nil {
				if len(*value) > remaining {
					return false
				}
				remaining -= len(*value)
			}
		}
	}
	return true
}
