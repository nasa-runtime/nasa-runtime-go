# Security policy

[中文](SECURITY.md) | [English](SECURITY.en.md)

## Reporting

Include the affected commit, Go version, public API, deployment boundary and reachable network surface. Use private vulnerability reporting under this repository's GitHub Security → Advisories. If unavailable, open an issue containing no technical details and request a private channel. Do not disclose exploit details, credentials, real targets or business data publicly.

No separate long-term-support version commitment is implied; scope follows actual branches, commits and advisories.

## Sensitive areas

Report authentication/authorization or tenant-routing bypasses, stale authority acceptance, secret disclosure, incorrect SQL commit classification, publication of uncommitted facts, Redis claim/ACK/ID-ledger failures, Saga identity recovery errors, unbounded resources and unsafe file paths.

naweb media-type wrappers do not authenticate or strictly validate request bodies. naws requires Authorize and defaults to a denying inbound policy, but frame/queue limits do not bound total connections or process memory. Hosts must bound image/file resources and paths.

ncrypto exposes ECB, CBC, RSA PKCS#1 v1.5 and private-key compatibility operations without the equivalent Rust feature isolation or NC1/NC2 interface. Select algorithms, encodings and authenticated context explicitly; a compatibility format is not a general security envelope.

Bind SQL parameters, isolate cache keys and preserve durable idempotency facts outside disposable caches. Ordinary locks do not automatically fence external writes. Saga security combines a trusted fixed target, nonce/HMAC and server authorization; payload identity is not authority.

## Dependencies and deployment

Pin go.mod/go.sum and assess dependencies against actual reachable components. The host implements TLS, ACLs, secret rotation, network isolation, retention and capacity. Underlying errors and panic values may contain sensitive data; redacted default formatting does not authorize exposing their raw causes.
