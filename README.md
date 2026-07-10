# NATS-ADK-Proxy

The wire contract for invoking a [Google ADK v2](https://pkg.go.dev/google.golang.org/adk/v2)
agent's REST/A2A surface over [NATS](https://nats.io) request-reply, plus a
thin, optional Go client for it.

Bodies are forwarded byte-for-byte — no envelope, no base64 — via NATS
message headers carrying the rest of the HTTP semantics, so REST/A2A/JSON-RPC
clients work against it unmodified. Any NATS client, in any language, can
implement the protocol directly; the `client` package here is just a
convenience for Go consumers.

The gateway that actually serves this contract (spinning up a real ADK REST
server on a loopback port and reverse-proxying NATS traffic to it) lives in
[Botson-ADKv2](https://github.com/Savs-Agents/Botson-ADKv2)'s
`internal/adkgateway` — this repo used to host that code too, but it only
ever had one consumer, so it moved in-repo where it's easier to adapt.
`protocol` and `client` stayed here since a second project,
[Botson-TUI](https://github.com/Savs-Agents/Botson-TUI), depends on `client`
directly, and both packages are deliberately dependency-light (no
`google.golang.org/adk/v2` or `genai` imports at all) so a thin Go client
doesn't have to pull in Botson's full stack just to talk NATS.

## Install

```sh
go get github.com/Savs-Agents/NATS-ADK-Proxy/client
```

## Usage

```go
nc, _ := nats.Connect(nats.DefaultURL)
c := client.New(nc)

resp, err := c.Do(ctx, http.MethodGet, "/api/list-apps", nil, nil)
```

## Wire protocol

This is the full contract (also documented via godoc on the `protocol` package).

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

- `.../protocol` — subject builders and NATS header constants; the wire spec.
- `.../client` — a thin, optional Go convenience client over the protocol.

## Development

```sh
go build ./...
go vet ./...
go test ./...
```
