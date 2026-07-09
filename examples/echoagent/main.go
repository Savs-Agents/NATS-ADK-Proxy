// Command echoagent is a minimal, runnable example wiring an ADK agent (with
// no LLM/API key required) through NATS-ADK-Proxy. It's meant for manually
// verifying the proxy end-to-end: run it against a local nats-server, then
// invoke it with the client package or any NATS client following the
// protocol package's wire contract.
package main

import (
	"context"
	"iter"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/genai"

	"github.com/nats-io/nats.go"

	"google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/cmd/launcher"
	"google.golang.org/adk/v2/session"

	adkproxy "github.com/Savs-Agents/NATS-ADK-Proxy"
)

func main() {
	natsURL := nats.DefaultURL
	if v := os.Getenv("NATS_URL"); v != "" {
		natsURL = v
	}

	nc, err := nats.Connect(natsURL)
	if err != nil {
		log.Fatalf("connect to NATS at %s: %v", natsURL, err)
	}
	defer nc.Close()

	echoAgent, err := agent.New(agent.Config{
		Name:        "echo_agent",
		Description: "Echoes back the caller's latest message; has no LLM dependency.",
		Run:         runEcho,
	})
	if err != nil {
		log.Fatalf("create echo agent: %v", err)
	}

	proxy, err := adkproxy.New(adkproxy.Config{
		NATSConn: nc,
		ADK: launcher.Config{
			AgentLoader:    agent.NewSingleLoader(echoAgent),
			SessionService: session.InMemoryService(),
		},
		Logger: slog.Default(),
	})
	if err != nil {
		log.Fatalf("create proxy: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Println("NATS-ADK-Proxy echo agent example running; Ctrl+C to stop")
	log.Println(`try: client.New(nc).Do(ctx, "GET", "/api/list-apps", nil, nil)`)
	if err := proxy.Run(ctx); err != nil {
		log.Fatalf("proxy exited: %v", err)
	}
}

// runEcho yields a single event echoing back the last "user" message in the
// session, without calling any LLM.
func runEcho(ctx agent.InvocationContext) iter.Seq2[*session.Event, error] {
	return func(yield func(*session.Event, error) bool) {
		text := "(no input)"
		if sess := ctx.Session(); sess != nil {
			for e := range sess.Events().All() {
				if e.Author == "user" && e.Content != nil && len(e.Content.Parts) > 0 && e.Content.Parts[0].Text != "" {
					text = e.Content.Parts[0].Text
				}
			}
		}

		ev := session.NewEvent(ctx, ctx.InvocationID())
		ev.Author = ctx.Agent().Name()
		ev.Content = genai.NewContentFromText("echo: "+text, genai.RoleModel)
		yield(ev, nil)
	}
}
