// Package adkproxy fronts a Google ADK v2 agent — served through
// google.golang.org/adk/v2/cmd/launcher/prod's REST API and A2A protocol —
// with a NATS gateway, so any NATS consumer can invoke the agent as a
// microservice without speaking HTTP directly. See package protocol for the
// wire contract other clients implement.
package adkproxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"google.golang.org/adk/v2/cmd/launcher"

	"github.com/Savs-Agents/NATS-ADK-Proxy/internal/backend"
	"github.com/Savs-Agents/NATS-ADK-Proxy/internal/gateway"
)

// Config configures a Proxy.
type Config struct {
	// NATSConn is the NATS connection to serve requests on. Required.
	NATSConn *nats.Conn

	// ADK is the ADK launcher configuration, passed through to
	// prod.NewLauncher(). ADK.AgentLoader is required; other fields fall
	// back to ADK's own defaults (e.g. an in-memory SessionService) when
	// left zero.
	ADK launcher.Config

	// SubjectPrefix is the NATS subject prefix; defaults to "adk".
	SubjectPrefix string

	// QueueGroup, if set, makes this Proxy join a NATS queue group so
	// multiple Proxy instances load-balance requests for horizontal scaling.
	QueueGroup string

	// Port is the loopback port the backend ADK server binds to; 0 (the
	// default) picks a free ephemeral port.
	Port int

	// RequestTimeout bounds each request forwarded to the backend; defaults to 30s.
	RequestTimeout time.Duration

	// Logger is used for diagnostics; defaults to slog.Default().
	Logger *slog.Logger
}

// Proxy fronts an ADK agent with a NATS gateway.
type Proxy struct {
	cfg Config

	mu      sync.RWMutex
	backend *backend.Backend
}

// New validates cfg and returns a Proxy ready to Run.
func New(cfg Config) (*Proxy, error) {
	if cfg.NATSConn == nil {
		return nil, errors.New("adkproxy: Config.NATSConn is required")
	}
	if cfg.ADK.AgentLoader == nil {
		return nil, errors.New("adkproxy: Config.ADK.AgentLoader is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Proxy{cfg: cfg}, nil
}

// Run starts the ADK backend, waits for it to become ready, starts the NATS
// gateway, and blocks until ctx is cancelled or a fatal error occurs. On
// return, both the gateway and the backend have been shut down.
func (p *Proxy) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	b, err := backend.Start(runCtx, p.cfg.ADK, p.cfg.Port)
	if err != nil {
		return fmt.Errorf("adkproxy: start backend: %w", err)
	}
	p.setBackend(b)
	defer p.setBackend(nil)

	gw := gateway.New(p.cfg.NATSConn, b.BaseURL(), gateway.Options{
		SubjectPrefix:  p.cfg.SubjectPrefix,
		QueueGroup:     p.cfg.QueueGroup,
		RequestTimeout: p.cfg.RequestTimeout,
		Logger:         p.cfg.Logger,
	})
	if err := gw.Start(); err != nil {
		return fmt.Errorf("adkproxy: start gateway: %w", err)
	}
	defer gw.Close()

	select {
	case <-ctx.Done():
		cancel()
		<-b.Done()
		return nil
	case <-b.Done():
		if err := b.Err(); err != nil {
			return fmt.Errorf("adkproxy: backend exited unexpectedly: %w", err)
		}
		return errors.New("adkproxy: backend exited unexpectedly")
	}
}

// Addr returns the backend's local HTTP base URL (e.g.
// "http://127.0.0.1:8080"), useful for health checks/debugging. It returns ""
// when the Proxy isn't currently running.
func (p *Proxy) Addr() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.backend == nil {
		return ""
	}
	return p.backend.BaseURL()
}

func (p *Proxy) setBackend(b *backend.Backend) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.backend = b
}
