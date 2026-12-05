# pbnats

Protobuf-friendly helpers for [NATS](https://nats.io) — JetStream KV, pub/sub, request/reply, and micro services.

```go
import "github.com/tfishwick/pbnats"
```

## Install

```bash
go get github.com/tfishwick/pbnats
```

## What's included

- **KV** — typed JetStream key-value with protobuf (or JSON) encode/decode, watchers, and an in-memory cache
- **Pub** — JetStream publishers for protobuf messages
- **Requestor** — NATS request/reply with protobuf payloads and correlation headers
- **Micro** — gRPC-style service registration over NATS micro, with validation and tracing headers

Wire format defaults to protobuf; JSON is available via `WireFormatJSON`.

## Examples

- [`examples/kvwatch`](examples/kvwatch) — stream a KV bucket to a web page over SSE, with a reusable
  Go handler, proto envelope, and TypeScript/React client.

## Design notes

- [Background jobs on NATS](docs/jobs.md) — a JetStream work queue plus a KV bucket of job state,
  watched live from the UI.

## License

MIT
