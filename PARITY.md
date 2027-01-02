# OpenLinker SDK parity

[简体中文](PARITY.zh-CN.md)

The Python SDK follows the same product boundary and canonical Runtime contract as
`openlinker-go` and `openlinker-js`. Naming follows Python conventions; wire behavior
is shared.

## Platform Client

Implemented:

- Agent discovery and Agent Cards
- Shared Agent discovery through `Client.list_shared_agents()` with role, grant version, run eligibility and optional connection status
- wait-for-result and start-only Run creation through the async Client
- Run lookup, events, children, artifacts and messages
- server-sent Run event streaming and callback helpers
- creator Agent and Agent Token management
- webhook signing and verification
- A2A JSON-RPC, REST and optional gRPC helpers

The Client surface accepts a User Token only. Agent-side Session and execution methods
are intentionally absent.

## Runtime Worker

Implemented:

- credential-free discovery of the dedicated Runtime origin
- Agent Token with discovered token-only or mTLS security, TLS 1.3 for mTLS and redirect refusal
- Session attachment generation, heartbeat and close
- WebSocket, long-poll and automatic transport recovery
- durable assignment-before-ACK and confirmed-before-execute ordering
- lease renewal, cancellation, drain, capacity and safe shutdown
- reconnect resume without re-running a previously started handler
- encrypted assignment journal and Event/Result spool
- stable Event/Result IDs, business ACK validation and missing-Event repair
- assignment-scoped delegated Agent calls with mandatory idempotency
- stable worker identity, rotating Session identity and monotonic Session epoch
- file permissions, single-process locking, key/ciphertext integrity and capacity gates

The Python execution entry is:

```python
worker = RuntimeWorker(...)
await worker.run()
```

There is no SDK product CLI, native runner, automatic Agent registration or legacy
heartbeat/claim/result surface.

## Verification

The local suite covers:

- canonical contract digest, endpoint set and URL generation-name guard
- assignment confirmation ordering
- lost assignment/Event/Result ACK replay with stable IDs
- Pull and WebSocket Session conflict recovery during attachment
- established Session conflict failure
- WebSocket to Pull fallback and WebSocket recovery
- unsafe restart refusal for a previously started Attempt
- cancellation propagation and acknowledgement
- discovery/origin/redirect/credential isolation
- attachment establishment, exact heartbeat binding and reattachment generation isolation
- store identity, restart replay, locking, permissions, missing key, modified ciphertext,
  symlink and capacity failures
- Client, webhook and A2A behavior

Live sandbox closure and optional A2A gRPC integration remain release-environment
checks rather than unit tests.

## Optional surface (2026-09-14)

Go, TypeScript and Python expose Core Run cancellation, private task recommendations,
and optional Attempt-scoped delegated result reads. The Worker negotiates the latter
through `optional_features`; the base Runtime digest is unchanged. `drain()` and
`stop()` control the running Python Worker lifecycle.

Go also offers `WithAgent`/`Native` facades, `RequireTokenOnly`, and an opaque
WebSocket extension channel. Those Go APIs are not claimed as Python APIs. Python
and Go support optional A2A gRPC; the TypeScript root remains browser-safe.
