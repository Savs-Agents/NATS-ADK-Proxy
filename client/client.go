// Package client is a thin, optional Go convenience wrapper over the wire
// protocol defined in package protocol. It exists for Go consumers and for
// this repository's own tests; it is not required to talk to a Proxy — any
// NATS client, in any language, can implement the same protocol directly.
package client

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/Savs-Agents/NATS-ADK-Proxy/protocol"
)

// Response is a REST/A2A response received back over NATS.
type Response struct {
	// Status is the HTTP status code. It is left at 0 for A2A/agent-card
	// responses, which the gateway doesn't tag with a status.
	Status int
	Header http.Header
	Body   []byte
}

// Client is bound to a NATS connection and a subject prefix.
type Client struct {
	nc            *nats.Conn
	subjectPrefix string
	timeout       time.Duration
}

// Option configures a Client.
type Option func(*Client)

// WithSubjectPrefix sets the subject prefix used to build request subjects;
// defaults to protocol.DefaultSubjectPrefix. Must match the Proxy's
// configured SubjectPrefix.
func WithSubjectPrefix(prefix string) Option {
	return func(c *Client) { c.subjectPrefix = prefix }
}

// WithTimeout sets the default request timeout, used when ctx passed to a
// call has no deadline (or a later one); defaults to 10s.
func WithTimeout(d time.Duration) Option {
	return func(c *Client) { c.timeout = d }
}

// New creates a Client bound to nc.
func New(nc *nats.Conn, opts ...Option) *Client {
	c := &Client{
		nc:            nc,
		subjectPrefix: protocol.DefaultSubjectPrefix,
		timeout:       10 * time.Second,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Do issues a REST call over NATS, e.g.
// Do(ctx, http.MethodGet, "/api/list-apps", nil, nil).
func (c *Client) Do(ctx context.Context, method, path string, header http.Header, body []byte) (*Response, error) {
	req := nats.NewMsg(protocol.RESTSubject(c.subjectPrefix, method))
	req.Header = make(nats.Header)
	req.Header.Set(protocol.HeaderPath, path)
	protocol.EncodeForwardedHeaders(req.Header, header)
	req.Data = body

	return c.request(ctx, req)
}

// A2AInvoke sends a raw A2A JSON-RPC request body. If v1 is true it targets
// the A2A 1.0 endpoint (/a2a/v1/invoke), otherwise the 0.3 compat endpoint
// (/a2a/invoke).
func (c *Client) A2AInvoke(ctx context.Context, v1 bool, body []byte) (*Response, error) {
	subject := protocol.A2AV0InvokeSubject(c.subjectPrefix)
	if v1 {
		subject = protocol.A2AV1InvokeSubject(c.subjectPrefix)
	}
	req := nats.NewMsg(subject)
	req.Data = body
	return c.request(ctx, req)
}

// AgentCard fetches the well-known A2A agent card.
func (c *Client) AgentCard(ctx context.Context) (*Response, error) {
	return c.request(ctx, nats.NewMsg(protocol.A2AAgentCardSubject(c.subjectPrefix)))
}

func (c *Client) request(ctx context.Context, req *nats.Msg) (*Response, error) {
	timeout := c.timeout
	if deadline, ok := ctx.Deadline(); ok {
		if d := time.Until(deadline); d > 0 && d < timeout {
			timeout = d
		}
	}

	type result struct {
		msg *nats.Msg
		err error
	}
	ch := make(chan result, 1)
	go func() {
		msg, err := c.nc.RequestMsg(req, timeout)
		ch <- result{msg, err}
	}()

	var reply *nats.Msg
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("adkproxy client: request %q: %w", req.Subject, ctx.Err())
	case r := <-ch:
		if r.err != nil {
			return nil, fmt.Errorf("adkproxy client: request %q: %w", req.Subject, r.err)
		}
		reply = r.msg
	}

	if msg := protocol.GatewayError(reply.Header); msg != "" {
		return nil, fmt.Errorf("adkproxy client: gateway error: %s", msg)
	}

	resp := &Response{
		Header: protocol.DecodeForwardedHeaders(reply.Header),
		Body:   reply.Data,
	}
	if status, ok := protocol.Status(reply.Header); ok {
		resp.Status = status
	}
	return resp, nil
}
