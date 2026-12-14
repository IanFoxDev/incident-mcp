package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// serveHTTP serves MCP at /mcp to clients with one of the configured bearer
// tokens, and /healthz to anyone, until ctx ends.
func serveHTTP(ctx context.Context, s *server.Server, cfg config.HTTPServer, log *audit.Log, stderr io.Writer) error {
	if len(cfg.Tokens) == 0 {
		return errors.New("serve -http needs at least one token under http.tokens in the config")
	}
	mcpHandler := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return s.MCP() },
		&mcp.StreamableHTTPOptions{SessionTimeout: 30 * time.Minute},
	)
	mux := http.NewServeMux()
	mux.Handle("/mcp", auth.RequireBearerToken(verifier(cfg.Tokens, log), &auth.RequireBearerTokenOptions{
		// The tokens are configured, not issued: they have no expiry to check.
		AllowMissingExpiration: true,
	})(mcpHandler))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	fmt.Fprintf(stderr, "incident-mcp: serving MCP on http://%s/mcp\n", ln.Addr())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdown)
	}
}

// verifier accepts the configured tokens. It compares hashes in constant time
// against every token, so neither the answer's time nor its content says which
// token came close. An unknown token is written to the audit log.
func verifier(tokens []config.Token, log *audit.Log) auth.TokenVerifier {
	type known struct {
		name string
		sum  [32]byte
	}
	var ks []known
	for _, t := range tokens {
		ks = append(ks, known{t.Name, sha256.Sum256([]byte(t.Token))})
	}
	return func(_ context.Context, token string, req *http.Request) (*auth.TokenInfo, error) {
		sum := sha256.Sum256([]byte(token))
		name := ""
		for _, k := range ks {
			if subtle.ConstantTimeCompare(sum[:], k.sum[:]) == 1 {
				name = k.name
			}
		}
		if name == "" {
			host, _, _ := net.SplitHostPort(req.RemoteAddr)
			_ = log.Write(audit.Entry{Time: time.Now().UTC(), Client: "unknown", Tool: "http", Error: "unknown bearer token from " + host})
			return nil, auth.ErrInvalidToken
		}
		// UserID also binds the MCP session to the token: another token cannot
		// take it over.
		return &auth.TokenInfo{UserID: name}, nil
	}
}

// healthcheck asks /healthz, for images that have no curl.
func healthcheck(ctx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	url := fs.String("url", "http://127.0.0.1:8080/healthz", "address to ask")
	if fs.Parse(args) != nil {
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, *url, nil)
	if err != nil {
		fmt.Fprintln(stderr, "incident-mcp:", err)
		return 1
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Fprintln(stderr, "incident-mcp:", err)
		return 1
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintln(stderr, "incident-mcp: healthz answered", resp.Status)
		return 1
	}
	return 0
}
