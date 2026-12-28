# dap-go

Reusable Go Debug Adapter Protocol (DAP) server runtime, utilities, proxy framing, and an in-process test harness built on top of [`github.com/google/go-dap`](https://github.com/google/go-dap).

## Packages

| Package | Purpose |
| --- | --- |
| `server` | Transport-agnostic DAP server (`ServeStdio`, `ServeConn`, `ListenAndServe`, `ListenAndServeMulti`, `ServeListenerMulti`), hardened TCP listening (loopback enforcement via `ValidateLoopbackAddr`, `ListenOption` handshake timeout, non-DAP/HTTP preamble rejection, single-active-session concurrency with teardown barrier), pure lifecycle state machine, typed `Handler` + `UnimplementedHandler`, thread-safe `Session` event emitter, and `UserError`/`SilentError` (`ShowUser`) helpers. |
| `handles` | Generic thread-safe `Map[T]` and per-scope `ScopedMap[K, T]` handle registries (Delve `handlesMap` pattern) with monotonic IDs, `Reset()` / `ResetScope(k)`, and `Page(total, start, count)` slice pagination. |
| `pathmap` | Bi-directional `Mapper` (`ToServer` / `ToClient`) for DAP `substitutePath` prefix rules. |
| `console` | Prefixed Debug Console meta-command router (e.g. `:sky ...`, `dlv ...`) for `evaluate(context="repl")`. |
| `proxy` | Bidirectional DAP message bridge with thread-safe out-of-band `OutputEvent` injection. |
| `daptest` | Synchronous in-process DAP test client (`StartPipe`, `Dial`) enforcing monotonic sequence numbers under `go test -race`. |

## Quick Check

```bash
go test -race ./...
```
