// Package httpget is the HTTP client of the sources read over HTTP, such as Loki
// and Tempo. It can send only GET requests, only to the paths its source names,
// and follows no redirects: a request that is anything else fails before it
// leaves the server.
package httpget

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ianfoxdev/incident-mcp/internal/config"
)

// MaxBody is the most bytes read from one response.
const MaxBody = 16 << 20

// Client reads one source.
type Client struct {
	base  *url.URL
	http  *http.Client
	paths []string
}

// New builds a client for c that may GET only paths. A path that ends in "/"
// allows everything under it.
func New(c config.HTTP, paths ...string) (*Client, error) {
	base, err := url.Parse(strings.TrimRight(c.URL, "/"))
	if err != nil {
		return nil, err
	}
	header := http.Header{}
	if c.Tenant != "" {
		header.Set("X-Scope-OrgID", c.Tenant)
	}
	if c.BearerToken != "" {
		header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	g := &guard{next: http.DefaultTransport, base: base.Path, paths: paths, header: header, user: c.Username, pass: c.Password}
	return &Client{
		base:  base,
		paths: paths,
		http: &http.Client{
			Transport: g,
			Timeout:   time.Minute,
			// A redirect could lead to another host with the credentials.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// Paths are the paths the client may read.
func (c *Client) Paths() []string { return c.paths }

// Get reads path with query q and decodes the JSON answer into out. A status
// other than 200 is an error that carries the start of the body, which is where
// Loki and Tempo explain a bad query.
func (c *Client) Get(ctx context.Context, path string, q url.Values, out any) error {
	u := *c.base
	u.Path += path
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			// The URL can hold credentials; the error without it says enough.
			return fmt.Errorf("GET %s: %w", path, ue.Err)
		}
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxBody+1))
	if err != nil {
		return fmt.Errorf("GET %s: %w", path, err)
	}
	if len(body) > MaxBody {
		return fmt.Errorf("GET %s: answer is over %d bytes", path, MaxBody)
	}
	if resp.StatusCode != http.StatusOK {
		return &StatusError{Path: path, Code: resp.StatusCode, Body: strings.TrimSpace(string(body[:min(len(body), 300)]))}
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("GET %s: %w", path, err)
	}
	return nil
}

// StatusError is an answer other than 200.
type StatusError struct {
	Path string
	Code int
	Body string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("GET %s: %d %s: %s", e.Path, e.Code, http.StatusText(e.Code), e.Body)
}

// guard is the transport: it refuses any request but a GET to an allowed path,
// and adds the credentials only to the requests it lets through.
type guard struct {
	next   http.RoundTripper
	base   string
	paths  []string
	header http.Header
	user   string
	pass   string
}

func (g *guard) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet {
		return nil, fmt.Errorf("refused: %s request, only GET is allowed", req.Method)
	}
	path, ok := strings.CutPrefix(req.URL.Path, g.base)
	if !ok || !g.allowed(path) {
		return nil, fmt.Errorf("refused: GET %s is not one of %s", req.URL.Path, strings.Join(g.paths, ", "))
	}
	req = req.Clone(req.Context())
	for k, v := range g.header {
		req.Header[k] = v
	}
	if g.user != "" {
		req.SetBasicAuth(g.user, g.pass)
	}
	return g.next.RoundTrip(req)
}

func (g *guard) allowed(path string) bool {
	if strings.Contains(path, "..") {
		return false
	}
	for _, p := range g.paths {
		if dir, ok := strings.CutSuffix(p, "/"); ok {
			// One more segment under the directory, and not an empty one.
			if rest, ok := strings.CutPrefix(path, dir+"/"); ok && rest != "" && !strings.Contains(rest, "/") {
				return true
			}
		} else if path == p {
			return true
		}
	}
	return false
}
