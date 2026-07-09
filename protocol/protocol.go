// Package protocol defines the wire contract between NATS clients and the
// ADK gateway: subject naming and the NATS message headers used to carry
// HTTP/A2A semantics over NATS request-reply.
//
// The protocol intentionally avoids a Go-specific envelope (no gob, no
// wrapping JSON) so that request/response bodies pass through byte-for-byte
// and any NATS client, in any language, can drive it.
//
// # Subjects
//
// Given a prefix (default "adk"):
//
//	<prefix>.rest.<METHOD>   REST call, e.g. "adk.rest.GET", "adk.rest.POST"
//	<prefix>.a2a.v1.invoke   A2A 1.0 JSON-RPC invoke
//	<prefix>.a2a.v0.invoke   A2A 0.3 compat JSON-RPC invoke
//	<prefix>.a2a.agentcard   A2A well-known agent card (GET)
//
// # Request message
//
// Published with a reply subject set (standard nats.Request):
//
//	Header "Adk-Path"        REST only: path + query to invoke, e.g. "/api/list-apps"
//	Header "Adk-Hdr-<Name>"  forwarded HTTP request headers
//	Data                     raw request body
//
// # Response message
//
// Published to the reply subject:
//
//	Header "Adk-Status"         HTTP status code, decimal string
//	Header "Adk-Hdr-<Name>"     forwarded HTTP response headers
//	Header "Adk-Gateway-Error"  set only when the gateway itself failed
//	                            (backend unreachable, bad method, timeout);
//	                            distinct from an upstream HTTP error status
//	Data                        raw response body
package protocol

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go"
)

// Header names used on NATS messages.
const (
	// HeaderPath carries the request path (+ query string) to invoke on the
	// REST backend. Only used on REST subjects; A2A subjects have a fixed
	// target path baked into the subject itself.
	HeaderPath = "Adk-Path"

	// HeaderStatus carries the HTTP status code of the response, as a decimal string.
	HeaderStatus = "Adk-Status"

	// HeaderGatewayError is set on a response when the gateway itself could
	// not complete the request, as opposed to the backend returning an HTTP
	// error status. Its value is a human-readable error message.
	HeaderGatewayError = "Adk-Gateway-Error"

	// HeaderPrefix prefixes forwarded HTTP headers on both requests and
	// responses, e.g. "Adk-Hdr-Authorization", "Adk-Hdr-Content-Type".
	HeaderPrefix = "Adk-Hdr-"
)

// DefaultSubjectPrefix is used when a configured subject prefix is empty.
const DefaultSubjectPrefix = "adk"

const (
	restToken         = "rest"
	a2aV1InvokeToken  = "a2a.v1.invoke"
	a2aV0InvokeToken  = "a2a.v0.invoke"
	a2aAgentCardToken = "a2a.agentcard"
)

// NormalizePrefix returns prefix, or DefaultSubjectPrefix if prefix is empty.
func NormalizePrefix(prefix string) string {
	if prefix == "" {
		return DefaultSubjectPrefix
	}
	return prefix
}

// RESTSubjectWildcard returns the subscription subject the gateway uses to
// receive REST requests for all methods, e.g. "adk.rest.*".
func RESTSubjectWildcard(prefix string) string {
	return NormalizePrefix(prefix) + "." + restToken + ".*"
}

// RESTSubject returns the subject a client publishes to invoke the REST API
// with the given HTTP method, e.g. RESTSubject("adk", http.MethodGet) ->
// "adk.rest.GET".
func RESTSubject(prefix, method string) string {
	return NormalizePrefix(prefix) + "." + restToken + "." + strings.ToUpper(method)
}

// MethodFromRESTSubject extracts the HTTP method token from a subject that
// matched RESTSubjectWildcard(prefix), e.g. "adk.rest.GET" -> "GET". Returns
// "" if the subject doesn't have the expected shape.
func MethodFromRESTSubject(prefix, subject string) string {
	want := NormalizePrefix(prefix) + "." + restToken + "."
	if !strings.HasPrefix(subject, want) {
		return ""
	}
	return subject[len(want):]
}

// IsValidHTTPMethod reports whether method is one of the HTTP methods this
// proxy forwards.
func IsValidHTTPMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	}
	return false
}

// A2AV1InvokeSubject returns the subject for the A2A 1.0 JSON-RPC invoke endpoint.
func A2AV1InvokeSubject(prefix string) string {
	return NormalizePrefix(prefix) + "." + a2aV1InvokeToken
}

// A2AV0InvokeSubject returns the subject for the A2A 0.3 compat JSON-RPC invoke endpoint.
func A2AV0InvokeSubject(prefix string) string {
	return NormalizePrefix(prefix) + "." + a2aV0InvokeToken
}

// A2AAgentCardSubject returns the subject for fetching the well-known agent card.
func A2AAgentCardSubject(prefix string) string {
	return NormalizePrefix(prefix) + "." + a2aAgentCardToken
}

// ForwardedHeaderName returns the NATS header name used to carry HTTP header
// h, e.g. "Authorization" -> "Adk-Hdr-Authorization".
func ForwardedHeaderName(h string) string {
	return HeaderPrefix + http.CanonicalHeaderKey(h)
}

// OriginalHeaderName reverses ForwardedHeaderName, returning "" if name isn't
// a forwarded-header key, e.g. "Adk-Hdr-Authorization" -> "Authorization".
func OriginalHeaderName(name string) string {
	if !strings.HasPrefix(name, HeaderPrefix) {
		return ""
	}
	return name[len(HeaderPrefix):]
}

// EncodeForwardedHeaders copies HTTP headers from src into dst using the
// Adk-Hdr- prefix convention. dst must be non-nil.
func EncodeForwardedHeaders(dst nats.Header, src http.Header) {
	for name, values := range src {
		key := ForwardedHeaderName(name)
		for _, v := range values {
			dst.Add(key, v)
		}
	}
}

// DecodeForwardedHeaders extracts forwarded HTTP headers from a NATS header
// (as populated by EncodeForwardedHeaders) into a new http.Header.
func DecodeForwardedHeaders(src nats.Header) http.Header {
	dst := make(http.Header)
	for name, values := range src {
		orig := OriginalHeaderName(name)
		if orig == "" {
			continue
		}
		for _, v := range values {
			dst.Add(orig, v)
		}
	}
	return dst
}

// SetStatus sets HeaderStatus on h to the decimal representation of code.
func SetStatus(h nats.Header, code int) {
	h.Set(HeaderStatus, strconv.Itoa(code))
}

// Status parses HeaderStatus from h. ok is false if the header is missing or
// not a valid integer.
func Status(h nats.Header) (code int, ok bool) {
	v := h.Get(HeaderStatus)
	if v == "" {
		return 0, false
	}
	code, err := strconv.Atoi(v)
	if err != nil {
		return 0, false
	}
	return code, true
}

// SetGatewayError sets HeaderGatewayError on h to msg.
func SetGatewayError(h nats.Header, msg string) {
	h.Set(HeaderGatewayError, msg)
}

// GatewayError returns the HeaderGatewayError value from h, or "" if unset.
func GatewayError(h nats.Header) string {
	return h.Get(HeaderGatewayError)
}
