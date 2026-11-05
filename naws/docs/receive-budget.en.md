# Receive capacity for long-lived connections

[中文](receive-budget.md) | [English](receive-budget.en.md)

The Go server separately limits frames, outer WebSocket messages, outbound queue items/bytes and concurrent Async handlers. See [naws](../README.md) (Chinese) for fields and defaults.

An outer message may contain several frames. Handler concurrency does not bound connection buffers, authentication waiters or payload copies retained by application code. The current Go implementation has no shared retained-byte owner or configurable total/unauthenticated connection admission limit. Hosts must bound these resources separately; MaxFrame is not a process memory budget.

Enqueueing, writing a socket, remote receipt and business commit are different acknowledgements. Congestion and disconnects may lose queued messages. Reconnection does not establish that an earlier message had no effect; reliable delivery needs application identity, acknowledgement and recovery.

A caller ceasing to wait does not end handler responsibility. Borrowed resources remain in use until callbacks actually exit. These limits describe the existing Go fields, without implying the broader Rust receive-owner contract.
