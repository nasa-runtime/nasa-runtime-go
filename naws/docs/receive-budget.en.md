# Receive capacity for long-lived connections

[中文](receive-budget.md) | [English](receive-budget.en.md)

The server sets separate limits for physical connections, unauthenticated admission, frames, outer WebSocket messages, outbound queue items and bytes, and concurrent async handlers. See [naws](../README.md) (Chinese) for fields and defaults.

An outer message may contain several frames. TCP and WebSocket share connection limits that apply before protocol processing. Successful authentication releases the unauthenticated slot while the session keeps its physical connection slot. If authentication times out while the callback is still running, the callback keeps the slot until it exits and remains part of graceful shutdown. The host must budget other buffers and payload copies retained by application code separately.

Enqueueing, writing a socket, remote receipt and business commit are different acknowledgements. Congestion and disconnects may lose queued messages. Reconnection does not establish that an earlier message had no effect; reliable delivery needs application identity, acknowledgement and recovery.

Borrowed resources remain in use until callbacks exit. Frame, connection, queue and handler limits each cover a distinct resource.
