# NATS-ADK-Proxy

A Go library that fronts a [Google ADK v2](https://pkg.go.dev/google.golang.org/adk/v2)
agent — served via `google.golang.org/adk/v2/cmd/launcher/prod` (its REST API
and A2A protocol) — with a [NATS](https://nats.io) gateway, so any NATS
consumer, in any language, can invoke the agent as a microservice without
speaking HTTP directly.

It runs the real `prod` launcher on a loopback port and reverse-proxies NATS
request-reply traffic to it, so REST/A2A behavior always matches upstream ADK
exactly (CORS, telemetry wiring, route set, etc. all come from Google's code,
not a reimplementation).

## Install

```sh
go get github.com/Savs-Agents/NATS-ADK-Proxy
```

## Usage

```go
loader := agent.NewSingleLoader(myAgent) // your google.golang.org/adk/v2 agent

nc, _ := nats.Connect(nats.DefaultURL)

p, err := adkproxy.New(adkproxy.Config{
    NATSConn: nc,
    ADK: launcher.Config{
        AgentLoader:    loader,
        SessionService: session.InMemoryService(),
    },
})
if err != nil {
    log.Fatal(err)
}

ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
defer stop()

log.Fatal(p.Run(ctx)) // blocks until ctx is cancelled
```

See [`examples/echoagent`](examples/echoagent) for a complete, runnable
program using a deterministic no-LLM agent (no API key required) — useful for
manually exercising the proxy against a local `nats-server`.

For a real, interactive demo, see [`examples/geminicli`](examples/geminicli):
it prompts for a Gemini API key, wires a real `llmagent`-backed ADK agent
through the proxy (with its own embedded NATS server, so nothing else needs
to be running), and gives you a REPL to chat with it — entirely over NATS.

```sh
go run ./examples/geminicli
```

Get a key at https://ai.google.dev/gemini-api/docs/api-key. The key is only
kept in memory for the process's lifetime and is never written to disk.

## Wire protocol

Any NATS client can talk to the gateway directly; this is the full contract
(also documented via godoc on the `protocol` package).

Bodies are forwarded byte-for-byte — no envelope, no base64 — via NATS
message headers carrying the rest of the HTTP semantics, so REST/A2A/JSON-RPC
clients work against it unmodified.

### Subjects

With subject prefix `<prefix>` (default `adk`):

| Subject | Backend route |
|---|---|
| `<prefix>.rest.<METHOD>` | `/api/*`, method+path per below |
| `<prefix>.a2a.v1.invoke` | `POST /a2a/v1/invoke` (A2A 1.0 JSON-RPC) |
| `<prefix>.a2a.v0.invoke` | `POST /a2a/invoke` (A2A 0.3 compat JSON-RPC) |
| `<prefix>.a2a.agentcard` | `GET /.well-known/agent-card.json` |

### Request message

Published with a reply subject set (standard `nats.Request`):

| NATS header | Meaning |
|---|---|
| `Adk-Path` | REST only: path + query to invoke, e.g. `/api/list-apps` |
| `Adk-Hdr-<Name>` | forwarded HTTP request header, e.g. `Adk-Hdr-Authorization` |

`Data` is the raw request body.

### Response message

| NATS header | Meaning |
|---|---|
| `Adk-Status` | HTTP status code, decimal string |
| `Adk-Hdr-<Name>` | forwarded HTTP response header |
| `Adk-Gateway-Error` | set only when the gateway itself failed (backend unreachable, bad method, timeout) — distinct from the backend returning an HTTP error status |

`Data` is the raw response body.

## Packages

- `github.com/Savs-Agents/NATS-ADK-Proxy` — `adkproxy.Config` / `adkproxy.New` / `(*Proxy).Run`, the main entry point.
- `.../protocol` — subject builders and NATS header constants; the wire spec.
- `.../client` — a thin, optional Go convenience client over the protocol.
- `.../examples/echoagent` — a runnable example with a no-LLM test agent.

## Scope / limitations

- **Streaming** (`run_sse`, A2A `message/stream`/`tasks/resubscribe`) is not
  yet implemented — only request-reply calls are proxied. The protocol is
  designed to extend to multi-message streamed replies without a breaking
  change later.
- **Message size**: NATS's default `max_payload` (~1MB) applies to forwarded
  bodies; large artifact uploads/downloads may need a higher `max_payload` on
  the NATS server.
- **Auth**: the gateway forwards whatever headers the caller supplies
  straight through to ADK's REST/A2A layer as-is. NATS-level authorization
  (accounts/permissions restricting which subjects a client may use) is left
  to the operator's NATS server configuration.

## Development

```sh
go build ./...
go vet ./...
go test ./...
```

Tests spin up an embedded `nats-server` and a real `prod` launcher instance
against a deterministic, LLM-free test agent — no external services or API
keys required.
