package httpget

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/ianfoxdev/incident-mcp/internal/config"
)

type seen struct {
	mu   sync.Mutex
	reqs []*http.Request
}

func server(t *testing.T) (*httptest.Server, *seen) {
	t.Helper()
	s := &seen{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.reqs = append(s.reqs, r)
		s.mu.Unlock()
		switch r.URL.Path {
		case "/gw/away":
			http.Redirect(w, r, "http://example.invalid/steal", http.StatusFound)
		case "/gw/broken":
			http.Error(w, "parse error at line 1, col 24", http.StatusBadRequest)
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv, s
}

func TestGet(t *testing.T) {
	srv, s := server(t)
	c, err := New(config.HTTP{URL: srv.URL + "/gw/", Tenant: "prod", BearerToken: "t0k"}, "/api/query", "/api/traces/", "/away", "/broken")
	if err != nil {
		t.Fatal(err)
	}
	var out struct{ OK bool }
	if err := c.Get(t.Context(), "/api/query", url.Values{"q": {`{app="x"}`}}, &out); err != nil || !out.OK {
		t.Fatal(err, out)
	}
	if err := c.Get(t.Context(), "/api/traces/abc", nil, &out); err != nil {
		t.Fatal(err)
	}
	r := s.reqs[0]
	if r.Method != http.MethodGet || r.URL.Path != "/gw/api/query" || r.URL.Query().Get("q") != `{app="x"}` ||
		r.Header.Get("X-Scope-OrgID") != "prod" || r.Header.Get("Authorization") != "Bearer t0k" {
		t.Fatalf("request %s %s %v", r.Method, r.URL, r.Header)
	}

	for path, want := range map[string]string{
		"/api/delete":          "not one of",
		"/api/traces/abc/more": "not one of",
		"/api/traces/":         "not one of",
		"/api/traces/../admin": "not one of",
		"/broken":              "400 Bad Request: parse error",
		"/away":                "302",
	} {
		if err := c.Get(t.Context(), path, nil, &out); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("GET %s: error %v, want %q", path, err, want)
		}
	}
	if len(s.reqs) != 4 {
		t.Errorf("%d requests reached the server, want 4: refused ones must not leave", len(s.reqs))
	}
}

func TestOnlyGet(t *testing.T) {
	srv, s := server(t)
	c, err := New(config.HTTP{URL: srv.URL + "/gw", Username: "u", Password: "p"}, "/api/query")
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/gw/api/query", strings.NewReader("{}"))
	resp, err := c.http.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "only GET") {
		t.Fatalf("POST: %v", err)
	}
	if len(s.reqs) != 0 {
		t.Fatal("a POST reached the server")
	}
	var out struct{}
	if err := c.Get(t.Context(), "/api/query", nil, &out); err != nil {
		t.Fatal(err)
	}
	if u, p, ok := s.reqs[0].BasicAuth(); !ok || u != "u" || p != "p" {
		t.Fatal("no basic auth")
	}
}

func TestErrorsHideCredentials(t *testing.T) {
	c, err := New(config.HTTP{URL: "http://user:secret@127.0.0.1:1"}, "/ready")
	if err != nil {
		t.Fatal(err)
	}
	var out struct{}
	err = c.Get(t.Context(), "/ready", nil, &out)
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("error %v", err)
	}
}
