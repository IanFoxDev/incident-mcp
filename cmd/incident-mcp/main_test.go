package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestCommands(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("limits:\n  rows: many\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		args   []string
		code   int
		stdout string
		stderr string
	}{
		"no command": {nil, 2, "", "Usage:"},
		"unknown":    {[]string{"run"}, 2, "", "Usage:"},
		"version":    {[]string{"version"}, 0, "dev", ""},
		"check":      {[]string{"check"}, 0, "no sources configured", ""},
		"bad config": {[]string{"check", "-config", bad}, 1, "", "bad.yaml"},
		"no file":    {[]string{"serve", "-config", filepath.Join(dir, "none.yaml")}, 1, "", "none.yaml"},
		"no tokens":  {[]string{"serve", "-http"}, 1, "", "at least one token"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(t.Context(), tc.args, &stdout, &stderr)
			if code != tc.code || !strings.Contains(stdout.String(), tc.stdout) || !strings.Contains(stderr.String(), tc.stderr) {
				t.Fatalf("code %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
			}
		})
	}
}

// TestCheckRefusesSuperuser runs check against the test database as its
// superuser, which must stop the start.
func TestCheckRefusesSuperuser(t *testing.T) {
	url := os.Getenv("INCIDENT_MCP_TEST_PG")
	if url == "" {
		if os.Getenv("INCIDENT_MCP_REQUIRE_DB") != "" {
			t.Fatal("INCIDENT_MCP_TEST_PG is not set")
		}
		t.Skip("INCIDENT_MCP_TEST_PG is not set")
	}
	cfg := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfg, []byte("postgres:\n  - name: main\n    url: ${TEST_PG}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_PG", url)
	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{"check", "-config", cfg}, &stdout, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "postgres main") || !strings.Contains(stderr.String(), "is a superuser") {
		t.Fatalf("code %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
}

// TestServeOverStdio builds the binary and talks to it the way Claude Code does:
// a child process, MCP on stdin and stdout, the audit log on stderr.
func TestServeOverStdio(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := filepath.Join(t.TempDir(), "incident-mcp")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	log := filepath.Join(t.TempDir(), "calls.jsonl")
	cfg := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfg, []byte("audit:\n  file: "+log+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	cmd := exec.CommandContext(ctx, bin, "serve", "-config", cfg)
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := cs.InitializeResult().ServerInfo; got.Name != "incident-mcp" || got.Version != "dev" {
		t.Fatalf("server %+v", got)
	}
	if !strings.Contains(cs.InitializeResult().Instructions, "only") {
		t.Fatalf("instructions %q", cs.InitializeResult().Instructions)
	}
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "sources"})
	if err != nil || res.IsError {
		t.Fatalf("%v %+v", err, res)
	}
	if err := cs.Close(); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	var e struct{ Tool, Client string }
	if err := json.Unmarshal(raw, &e); err != nil || e.Tool != "sources" || e.Client != "stdio" {
		t.Fatalf("audit log %q: %v", raw, err)
	}
}

// bearer adds a token to every request.
type bearer struct{ token string }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

func TestServeOverHTTP(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls.jsonl")
	cfg := filepath.Join(dir, "config.yaml")
	const token = "0123456789abcdef0123456789abcdef"
	if err := os.WriteFile(cfg, []byte(fmt.Sprintf("audit:\n  file: %s\nhttp:\n  listen: %s\n  tokens:\n    - {name: oncall, token: %s}\n", calls, addr, token)), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan int)
	go func() { done <- run(ctx, []string{"serve", "-http", "-config", cfg}, io.Discard, io.Discard) }()
	base := "http://" + addr
	for range 100 {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/healthz", nil)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	for name, header := range map[string]string{"none": "", "wrong": "Bearer " + strings.Repeat("x", 32)} {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/mcp", strings.NewReader("{}"))
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s token: %d", name, resp.StatusCode)
		}
	}

	client := mcp.NewClient(&mcp.Implementation{Name: "oncall-agent", Version: "1.0"}, nil)
	cs, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: base + "/mcp", HTTPClient: &http.Client{Transport: bearer{token}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "sources"})
	if err != nil || res.IsError {
		t.Fatal(err, res)
	}
	_ = cs.Close()
	if code := run(t.Context(), []string{"healthcheck", "-url", base + "/healthz"}, io.Discard, io.Discard); code != 0 {
		t.Errorf("healthcheck: %d", code)
	}
	if code := run(t.Context(), []string{"healthcheck", "-url", base + "/nothing"}, io.Discard, io.Discard); code != 1 {
		t.Errorf("healthcheck of a 404: %d", code)
	}
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d", code)
	}

	raw, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], `"client":"unknown"`) || !strings.Contains(lines[0], "unknown bearer token") {
		t.Fatalf("audit log:\n%s", raw)
	}
	var e struct{ Client, Agent, Tool string }
	if err := json.Unmarshal([]byte(lines[1]), &e); err != nil || e.Client != "oncall" || e.Agent != "oncall-agent 1.0" || e.Tool != "sources" {
		t.Fatalf("entry %s", lines[1])
	}
}
