package protocol_test

import (
	"net/http"
	"testing"

	"github.com/nats-io/nats.go"

	"github.com/Savs-Agents/NATS-ADK-Proxy/protocol"
)

func TestRESTSubjectRoundTrip(t *testing.T) {
	tests := []struct {
		prefix string
		method string
	}{
		{"", http.MethodGet},
		{"adk", http.MethodPost},
		{"custom", http.MethodDelete},
	}
	for _, tt := range tests {
		subj := protocol.RESTSubject(tt.prefix, tt.method)
		wantPrefix := protocol.NormalizePrefix(tt.prefix)
		if got := protocol.MethodFromRESTSubject(wantPrefix, subj); got != tt.method {
			t.Errorf("RESTSubject(%q,%q)=%q; MethodFromRESTSubject=%q, want %q", tt.prefix, tt.method, subj, got, tt.method)
		}
	}
}

func TestMethodFromRESTSubject_WrongPrefix(t *testing.T) {
	subj := protocol.RESTSubject("adk", http.MethodGet)
	if got := protocol.MethodFromRESTSubject("other", subj); got != "" {
		t.Errorf("expected empty method for mismatched prefix, got %q", got)
	}
}

func TestIsValidHTTPMethod(t *testing.T) {
	for _, m := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		if !protocol.IsValidHTTPMethod(m) {
			t.Errorf("IsValidHTTPMethod(%q) = false, want true", m)
		}
	}
	for _, m := range []string{"", "TRACE", "get", "CONNECT"} {
		if protocol.IsValidHTTPMethod(m) {
			t.Errorf("IsValidHTTPMethod(%q) = true, want false", m)
		}
	}
}

func TestForwardedHeaderRoundTrip(t *testing.T) {
	src := http.Header{}
	src.Set("Authorization", "Bearer xyz")
	src.Add("X-Custom", "a")
	src.Add("X-Custom", "b")

	h := make(nats.Header)
	protocol.EncodeForwardedHeaders(h, src)

	got := protocol.DecodeForwardedHeaders(h)
	if got.Get("Authorization") != "Bearer xyz" {
		t.Errorf("Authorization round-trip failed: got %q", got.Get("Authorization"))
	}
	if vs := got.Values("X-Custom"); len(vs) != 2 || vs[0] != "a" || vs[1] != "b" {
		t.Errorf("X-Custom round-trip failed: got %v", vs)
	}
}

func TestStatusRoundTrip(t *testing.T) {
	h := make(nats.Header)
	protocol.SetStatus(h, 404)
	code, ok := protocol.Status(h)
	if !ok || code != 404 {
		t.Errorf("Status round-trip failed: got %d, %v", code, ok)
	}
}

func TestStatus_Missing(t *testing.T) {
	h := make(nats.Header)
	if _, ok := protocol.Status(h); ok {
		t.Error("expected ok=false for missing status header")
	}
}

func TestGatewayErrorRoundTrip(t *testing.T) {
	h := make(nats.Header)
	protocol.SetGatewayError(h, "boom")
	if got := protocol.GatewayError(h); got != "boom" {
		t.Errorf("GatewayError round-trip failed: got %q", got)
	}
}

func TestFixedSubjects(t *testing.T) {
	if got, want := protocol.A2AV1InvokeSubject("adk"), "adk.a2a.v1.invoke"; got != want {
		t.Errorf("A2AV1InvokeSubject = %q, want %q", got, want)
	}
	if got, want := protocol.A2AV0InvokeSubject("adk"), "adk.a2a.v0.invoke"; got != want {
		t.Errorf("A2AV0InvokeSubject = %q, want %q", got, want)
	}
	if got, want := protocol.A2AAgentCardSubject("adk"), "adk.a2a.agentcard"; got != want {
		t.Errorf("A2AAgentCardSubject = %q, want %q", got, want)
	}
	if got, want := protocol.RESTSubjectWildcard("adk"), "adk.rest.*"; got != want {
		t.Errorf("RESTSubjectWildcard = %q, want %q", got, want)
	}
}
