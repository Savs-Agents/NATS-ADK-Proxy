// Command geminicli is a real, runnable NATS-ADK-Proxy demo: it prompts for
// a Gemini API key, wires a real Gemini-backed ADK agent through the proxy,
// and gives you a REPL to chat with it — entirely over NATS, using the
// client package's Do calls exactly like any other NATS consumer would.
//
// It starts its own embedded NATS server so there's nothing else to run
// first; in a real deployment the agent process and the CLI would be
// separate programs talking to a shared nats-server.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/genai"

	"google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/agent/llmagent"
	"google.golang.org/adk/v2/cmd/launcher"
	"google.golang.org/adk/v2/model/gemini"
	"google.golang.org/adk/v2/session"

	adkproxy "github.com/Savs-Agents/NATS-ADK-Proxy"
	"github.com/Savs-Agents/NATS-ADK-Proxy/client"
)

const (
	appName = "gemini_cli_agent"
	userID  = "cli-user"
)

func main() {
	ctx := context.Background()

	apiKey := promptAPIKey()
	if apiKey == "" {
		fatal("no API key entered")
	}

	model, err := gemini.NewModel(ctx, "gemini-3.1-flash-lite", &genai.ClientConfig{APIKey: apiKey})
	if err != nil {
		fatal("create gemini model: %v", err)
	}

	rootAgent, err := llmagent.New(llmagent.Config{
		Name:        appName,
		Model:       model,
		Description: "A general-purpose conversational assistant, reachable over NATS via NATS-ADK-Proxy.",
		Instruction: "You are a helpful, concise assistant.",
	})
	if err != nil {
		fatal("create agent: %v", err)
	}

	nc, srv, err := startEmbeddedNATS()
	if err != nil {
		fatal("start embedded NATS server: %v", err)
	}
	defer nc.Close()
	defer srv.Shutdown()

	proxy, err := adkproxy.New(adkproxy.Config{
		NATSConn: nc,
		ADK: launcher.Config{
			AgentLoader:    agent.NewSingleLoader(rootAgent),
			SessionService: session.InMemoryService(),
		},
		RequestTimeout: 60 * time.Second, // Gemini calls can be slower than the 30s default
	})
	if err != nil {
		fatal("create proxy: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- proxy.Run(runCtx) }()

	c := client.New(nc, client.WithTimeout(60*time.Second))
	sessionID := fmt.Sprintf("cli-%d", time.Now().UnixNano())

	fmt.Println("Starting agent...")
	if err := waitReady(ctx, c); err != nil {
		cancel()
		fatal("agent never became ready: %v", err)
	}
	if err := createSession(ctx, c, sessionID); err != nil {
		cancel()
		fatal("create session: %v", err)
	}

	fmt.Printf("Connected to %q over NATS. Type a message, or 'exit'/Ctrl+C to quit.\n\n", appName)
	repl(ctx, c, sessionID)

	cancel()
	select {
	case <-runErr:
	case <-time.After(5 * time.Second):
	}
}

func promptAPIKey() string {
	fmt.Print("Enter your Gemini API key: ")
	reader := bufio.NewReader(os.Stdin)
	line, _ := reader.ReadString('\n')
	return strings.TrimSpace(line)
}

func startEmbeddedNATS() (*nats.Conn, *natsserver.Server, error) {
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host:   "127.0.0.1",
		Port:   natsserver.RANDOM_PORT,
		NoLog:  true,
		NoSigs: true,
	})
	if err != nil {
		return nil, nil, err
	}
	go srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		return nil, nil, fmt.Errorf("embedded nats server not ready in time")
	}

	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		srv.Shutdown()
		return nil, nil, err
	}
	return nc, srv, nil
}

func waitReady(ctx context.Context, c *client.Client) error {
	deadline := time.Now().Add(20 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, lastErr = c.Do(reqCtx, http.MethodGet, "/api/list-apps", nil, nil)
		cancel()
		if lastErr == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return lastErr
}

func createSession(ctx context.Context, c *client.Client, sessionID string) error {
	path := fmt.Sprintf("/api/apps/%s/users/%s/sessions/%s", appName, userID, sessionID)
	resp, err := c.Do(ctx, http.MethodPost, path, nil, nil)
	if err != nil {
		return err
	}
	if resp.Status != http.StatusOK {
		return fmt.Errorf("status %d: %s", resp.Status, resp.Body)
	}
	return nil
}

// runAgentRequest mirrors adk-go's internal models.RunAgentRequest JSON
// shape (unexported outside the module, so redeclared here).
type runAgentRequest struct {
	AppName    string        `json:"appName"`
	UserID     string        `json:"userId"`
	SessionID  string        `json:"sessionId"`
	NewMessage genai.Content `json:"newMessage"`
}

// runEvent is the subset of adk-go's session.Event JSON shape this CLI cares about.
type runEvent struct {
	Author  string         `json:"author"`
	Content *genai.Content `json:"content"`
}

func repl(ctx context.Context, c *client.Client, sessionID string) {
	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("you> ")
		if !scanner.Scan() {
			fmt.Println()
			return
		}
		text := strings.TrimSpace(scanner.Text())
		if text == "" {
			continue
		}
		if text == "exit" || text == "quit" {
			return
		}

		reqBody, err := json.Marshal(runAgentRequest{
			AppName:    appName,
			UserID:     userID,
			SessionID:  sessionID,
			NewMessage: *genai.NewContentFromText(text, genai.RoleUser),
		})
		if err != nil {
			fmt.Println("error:", err)
			continue
		}

		reqCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		hdr := http.Header{}
		hdr.Set("Content-Type", "application/json")
		resp, err := c.Do(reqCtx, http.MethodPost, "/api/run", hdr, reqBody)
		cancel()
		if err != nil {
			fmt.Println("error:", err)
			continue
		}
		if resp.Status != http.StatusOK {
			fmt.Printf("error: status %d: %s\n", resp.Status, resp.Body)
			continue
		}

		var events []runEvent
		if err := json.Unmarshal(resp.Body, &events); err != nil {
			fmt.Println("error decoding response:", err)
			continue
		}
		for _, ev := range events {
			if ev.Content == nil {
				continue
			}
			for _, part := range ev.Content.Parts {
				if part.Text != "" {
					fmt.Printf("%s> %s\n", ev.Author, part.Text)
				}
			}
		}
	}
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
