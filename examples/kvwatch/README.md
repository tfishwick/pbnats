# kvwatch — live JetStream KV in the browser over SSE

Streams a `pbnats.KV[T]` bucket to a web page as Server-Sent Events. The page keeps a live
`key → value` map: the current values first, then each put and delete as it happens.

```bash
cd web && npm install && npm run build && cd ..
go run .          # embedded NATS + a FEEDS bucket that keeps changing
open http://localhost:8080
```

For frontend work run `go run .` and `cd web && npm run dev`; Vite proxies `/watch` to `:8080`.
`go run . -nats nats://host:4222` uses an existing NATS server instead of the embedded one.

## Reusable parts

| Part | File | What it does |
|---|---|---|
| Envelope | `proto/kvwatch/v1/kvwatch.proto` | `WatchEvent{op, key, revision, value}`; `value` is the protobuf binary of any value type |
| Server | `kvsse/kvsse.go` | `kvsse.Handler(kv, kvsse.Filter(">"))` — an `http.HandlerFunc` for any `pbnats.KV[T]` |
| Client | `web/src/kvwatch.ts` | `watchKV(url, Schema, onState)` — framework-free, returns a stop function |
| React | `web/src/useKVWatch.ts` | `const { values, loaded, connected } = useKVWatch(url, Schema)` |

Per-user or per-request keys: pass your own `kvsse.KeyFilter`, e.g. build `user.<id>.>` from the session.

## Protocol

Each connection sends `OP_PUT` for every current key, then one `OP_LOADED`, then live `OP_PUT` /
`OP_DELETE` (purges arrive as deletes). A comment line every 15s keeps proxies from closing idle streams.

EventSource reconnects on its own. Every reconnect replays the bucket, and `watchKV` swaps the
replay in only when `OP_LOADED` arrives, so the page never shows a half-filled list and keys deleted
while it was disconnected disappear. Until then it keeps the last state with `connected: false`.

SSE is one-way by design: writes go through ordinary requests (or a NATS micro service).

## Regenerating code

Generated Go (`gen/`) and TypeScript (`web/src/gen/`) are committed. After editing a `.proto`:

```bash
(cd web && npm install) && buf generate   # needs buf and protoc-gen-go on PATH
```
