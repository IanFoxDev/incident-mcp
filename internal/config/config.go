// Package config reads the YAML file that says which systems incident-mcp may read
// and how much of them it may return.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/ianfoxdev/incident-mcp/internal/mask"
)

// Config is the whole configuration file.
type Config struct {
	Audit  Audit  `yaml:"audit"`
	Limits Limits `yaml:"limits"`
	// Masking adds keys and patterns to the built-in rules, which stay on.
	Masking mask.Rules `yaml:"masking"`
	// Postgres are the databases to read. Each is a source with its own name.
	Postgres []Postgres `yaml:"postgres"`
	// Kafka are the clusters to read.
	Kafka []Kafka `yaml:"kafka"`
	// MongoDB are the deployments to read.
	MongoDB []MongoDB `yaml:"mongodb"`
	// Loki are the log stores to read.
	Loki []Loki `yaml:"loki"`
	// Tempo are the trace stores to read.
	Tempo []HTTP `yaml:"tempo"`
	// HTTPServer is how serve -http listens.
	HTTPServer HTTPServer `yaml:"http"`
}

// HTTPServer is the streamable HTTP transport, for running the server next to
// the systems it reads instead of on a laptop.
type HTTPServer struct {
	// Listen is the address, ":8080" by default.
	Listen string `yaml:"listen"`
	// Tokens are the bearer tokens a client may present. The name of the token
	// is the client in the audit log, so give each person or agent its own.
	Tokens []Token `yaml:"tokens"`
}

// Token is one client's bearer token.
type Token struct {
	Name  string `yaml:"name"`
	Token string `yaml:"token"`
}

// MinTokenLength is the shortest token accepted: 32 characters, such as the
// output of openssl rand -hex 16.
const MinTokenLength = 32

// HTTP is a source read over HTTP, such as Loki or Tempo.
type HTTP struct {
	Name string `yaml:"name"`
	// URL is where the API is, such as http://loki:3100; a path in it, such as
	// https://gateway/loki, is kept in front of every request.
	URL string `yaml:"url"`
	// Tenant is sent as X-Scope-OrgID when the store is multi-tenant.
	Tenant string `yaml:"tenant"`
	// BearerToken, or Username and Password, authenticate.
	BearerToken string `yaml:"bearer_token"`
	Username    string `yaml:"username"`
	Password    string `yaml:"password"`
}

// Loki is a log store.
type Loki struct {
	HTTP `yaml:",inline"`
	// Selector is the stream selector for searches that have none of their own,
	// such as by trace id; the default matches every stream with a service name.
	Selector string `yaml:"selector"`
	// Text is full, the default, or template: lines leave the server as their
	// shape, with field values and capitalized words taken out (ADR 0005).
	Text string `yaml:"text"`
	// KeepKeys are added to the keys whose values a template keeps, as
	// case-insensitive patterns such as order_* or *_ref.
	KeepKeys []string `yaml:"keep_keys"`
	// AllowWords are capitalized words a template keeps, such as Stripe.
	AllowWords []string `yaml:"allow_words"`
}

// Kafka is one cluster. Messages are read without a consumer group; see
// docs/kafka.md for the ACLs to give the principal.
type Kafka struct {
	Name    string   `yaml:"name"`
	Brokers []string `yaml:"brokers"`
	// TLS connects with TLS, checked against the system's roots.
	TLS  bool  `yaml:"tls"`
	SASL *SASL `yaml:"sasl"`
	// Peek are the topics kafka_peek may read messages from, as patterns such as
	// "*.dlq". Without them kafka_peek is off: message bodies are the data most
	// likely to hold personal data, so reading them is opted into per topic.
	Peek []string `yaml:"peek"`
}

// SASL is how a Kafka client authenticates.
type SASL struct {
	// Mechanism is PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512.
	Mechanism string `yaml:"mechanism"`
	Username  string `yaml:"username"`
	Password  string `yaml:"password"`
}

// Postgres is one database. Its role is checked at start and must not be able to
// write; see docs/postgres.md for how to create one.
type Postgres struct {
	// Name is what the agent passes as source, such as "orders".
	Name string `yaml:"name"`
	// URL is a connection URL; put the password in an environment variable:
	// postgres://incident_ro:${PG_PASSWORD}@db:5432/orders.
	URL string `yaml:"url"`
	// MaxScanRows is the largest table a named query may read whole; 100000 by
	// default. Larger ones refuse the query at start unless it has allow_scan.
	MaxScanRows int64 `yaml:"max_scan_rows"`
	// Queries are the named queries the agent may run, each its own tool; see
	// docs/named-queries.md.
	Queries []Query `yaml:"queries"`
}

// Query is a named query written by the operator: SQL with $1, $2 standing for
// the params in their order.
type Query struct {
	// Name is the tool name, such as find_order.
	Name string `yaml:"name"`
	// Description tells the agent when to use the query and what it returns.
	Description string  `yaml:"description"`
	SQL         string  `yaml:"sql"`
	Params      []Param `yaml:"params"`
	// AllowScan lets the query read a table larger than max_scan_rows whole. It
	// is the reason, such as "the table is partitioned by day and the query reads
	// one day", so the next reader of the file knows why.
	AllowScan string `yaml:"allow_scan"`
}

// Param is one parameter of a named query. Every param is required.
type Param struct {
	Name        string `yaml:"name"`
	Type        string `yaml:"type"`
	Description string `yaml:"description"`
	// Pattern is a regular expression a string must match whole, such as
	// ^ord_[0-9a-z]{12}$.
	Pattern string `yaml:"pattern"`
}

// ParamTypes are the types a param may have.
var ParamTypes = []string{"string", "int", "number", "bool", "uuid", "time"}

// DefaultMaxScanRows is max_scan_rows when the file leaves it out.
const DefaultMaxScanRows = 100000

// MaxQueries is how many named queries in all start without a note: past this
// an agent picks among tools worse.
const MaxQueries = 20

// reservedPrefixes are the starts of the built-in tool names.
var reservedPrefixes = []string{"pg_", "kafka_", "mongo_", "loki_", "tempo_", "incident_"}

var toolName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

func (q Query) check(tools map[string]bool) error {
	if err := checkTool(q.Name, q.Description, q.Params, ParamTypes, tools); err != nil {
		return err
	}
	if strings.TrimSpace(q.SQL) == "" {
		return fmt.Errorf("query %s: sql is empty", q.Name)
	}
	return nil
}

// checkTool checks what every named query has: a free tool name, a
// description, and params of the given types.
func checkTool(name, description string, ps []Param, types []string, tools map[string]bool) error {
	switch {
	case !toolName.MatchString(name):
		return fmt.Errorf("query name %q must be lower case letters, digits and _, at most 48", name)
	case name == "sources" || slices.ContainsFunc(reservedPrefixes, func(p string) bool { return strings.HasPrefix(name, p) }):
		return fmt.Errorf("query %s: the name is taken by built-in tools (sources, %s...)", name, strings.Join(reservedPrefixes, "..., "))
	case tools[name]:
		return fmt.Errorf("query %s: the name is used twice", name)
	case strings.TrimSpace(description) == "":
		return fmt.Errorf("query %s: description is empty; it is how the agent knows when to call it", name)
	}
	tools[name] = true
	params := map[string]bool{}
	for i, p := range ps {
		switch {
		case !toolName.MatchString(p.Name):
			return fmt.Errorf("query %s: param %d: name %q must be lower case letters, digits and _", name, i+1, p.Name)
		case params[p.Name]:
			return fmt.Errorf("query %s: param %s is declared twice", name, p.Name)
		case !slices.Contains(types, p.Type):
			return fmt.Errorf("query %s: param %s: type %q, use one of %s", name, p.Name, p.Type, strings.Join(types, ", "))
		case p.Pattern != "" && p.Type != "string":
			return fmt.Errorf("query %s: param %s: pattern applies to strings only", name, p.Name)
		}
		if p.Pattern != "" {
			if _, err := regexp.Compile(p.Pattern); err != nil {
				return fmt.Errorf("query %s: param %s: pattern: %w", name, p.Name, err)
			}
		}
		params[p.Name] = true
	}
	return nil
}

// MongoDB is one deployment: a replica set, a sharded cluster through mongos,
// or a single server. Its user is checked at start and must not be able to
// write anywhere; see docs/mongodb.md for the roles to give it.
type MongoDB struct {
	// Name is what the agent passes as source.
	Name string `yaml:"name"`
	// URI is a connection string; put the password in an environment variable:
	// mongodb://incident_ro:${MONGO_PASSWORD}@db-1,db-2/?replicaSet=rs0&authSource=admin.
	URI string `yaml:"uri"`
	// MaxScanDocs is the largest collection a named query may read whole;
	// 100000 by default.
	MaxScanDocs int64 `yaml:"max_scan_docs"`
	// Queries are the named queries the agent may run, each its own tool.
	Queries []MongoQuery `yaml:"queries"`
}

// MongoQuery is a named find or aggregate written by the operator. Values of
// the form {$param: name} are replaced with the params the agent passes.
type MongoQuery struct {
	Name        string `yaml:"name"`
	Description string `yaml:"description"`
	Database    string `yaml:"database"`
	Collection  string `yaml:"collection"`
	// Filter, Projection and Sort make a find; Pipeline an aggregate. They stay
	// YAML nodes so the order of keys, which a sort depends on, is kept.
	Filter     yaml.Node `yaml:"filter"`
	Projection yaml.Node `yaml:"projection"`
	Sort       yaml.Node `yaml:"sort"`
	Pipeline   yaml.Node `yaml:"pipeline"`
	Params     []Param   `yaml:"params"`
	AllowScan  string    `yaml:"allow_scan"`
}

// MongoParamTypes are the types a param of a MongoDB query may have.
var MongoParamTypes = []string{"string", "int", "number", "bool", "uuid", "time", "objectid"}

func (q MongoQuery) check(tools map[string]bool) error {
	if err := checkTool(q.Name, q.Description, q.Params, MongoParamTypes, tools); err != nil {
		return err
	}
	isFind := q.Filter.Kind != 0 || q.Projection.Kind != 0 || q.Sort.Kind != 0
	switch {
	case q.Database == "" || q.Collection == "":
		return fmt.Errorf("query %s: database and collection are required", q.Name)
	case isFind == (q.Pipeline.Kind != 0):
		return fmt.Errorf("query %s: give filter (with projection and sort if needed) for a find, or pipeline for an aggregate", q.Name)
	case q.Pipeline.Kind != 0 && q.Pipeline.Kind != yaml.SequenceNode:
		return fmt.Errorf("query %s: pipeline must be a list of stages", q.Name)
	}
	for _, n := range []*yaml.Node{&q.Filter, &q.Projection, &q.Sort} {
		if n.Kind != 0 && n.Kind != yaml.MappingNode {
			return fmt.Errorf("query %s: line %d: filter, projection and sort are maps", q.Name, n.Line)
		}
	}
	return nil
}

// Audit says where the log of tool calls goes.
type Audit struct {
	// File is appended to, one JSON object per line. Empty means stderr, which an
	// MCP client over stdio keeps in its server log.
	File string `yaml:"file"`
}

// Limits bound what one tool call may cost the systems it reads and the agent's
// context.
type Limits struct {
	// Rows is the most rows, messages or log lines one tool returns.
	Rows int `yaml:"rows"`
	// Bytes is the most bytes of JSON one tool returns.
	Bytes int `yaml:"bytes"`
	// Text is the most bytes of one string in a result, such as a log line or a
	// message body; longer ones are cut after masking.
	Text int `yaml:"text"`
	// Timeout is how long one tool call may take, including its queries.
	Timeout Duration `yaml:"timeout"`
	// Window is the longest time range a log search may cover.
	Window Duration `yaml:"window"`
}

// Defaults are used for every limit the file leaves out.
var Defaults = Limits{Rows: 50, Bytes: 32 << 10, Text: 2 << 10, Timeout: Duration(10 * time.Second), Window: Duration(time.Hour)}

// Duration is a time.Duration written as "10s" or "2m" in YAML.
type Duration time.Duration

// UnmarshalYAML parses a duration such as "10s".
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %q is not a duration such as 10s", n.Line, n.Value)
	}
	*d = Duration(v)
	return nil
}

// Load reads and checks the configuration file at path.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := Parse(raw, os.LookupEnv)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

var sourceName = regexp.MustCompile(`^[a-z][a-z0-9_-]*$`)

var word = regexp.MustCompile(`^\pL+$`)

// check fills in the defaults of a log store and checks its text settings.
func (l *Loki) check() error {
	if l.Selector == "" {
		l.Selector = `{service_name=~".+"}`
	}
	switch l.Text {
	case "":
		l.Text = "full"
	case "full", "template":
	default:
		return fmt.Errorf("loki %s: text %q, use full or template", l.Name, l.Text)
	}
	if l.Text == "full" && len(l.KeepKeys)+len(l.AllowWords) > 0 {
		return fmt.Errorf("loki %s: keep_keys and allow_words apply only with text: template", l.Name)
	}
	for _, k := range l.KeepKeys {
		if _, err := path.Match(k, ""); err != nil || k == "" {
			return fmt.Errorf("loki %s: keep_keys pattern %q is not valid", l.Name, k)
		}
	}
	for _, w := range l.AllowWords {
		if !word.MatchString(w) {
			return fmt.Errorf("loki %s: allow_words %q must be one word of letters", l.Name, w)
		}
	}
	return nil
}

var variable = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Parse reads a configuration from YAML. ${NAME} is replaced with the environment
// variable NAME, so passwords stay out of the file; an unset variable is an error,
// not an empty string in the middle of a connection URL.
func Parse(raw []byte, lookup func(string) (string, bool)) (*Config, error) {
	var missing []string
	raw = variable.ReplaceAllFunc(raw, func(m []byte) []byte {
		name := string(variable.FindSubmatch(m)[1])
		v, ok := lookup(name)
		if !ok {
			missing = append(missing, name)
		}
		return []byte(v)
	})
	if len(missing) > 0 {
		return nil, fmt.Errorf("environment variables not set: %v", missing)
	}

	c := &Config{}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(c); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if c.Limits.Rows == 0 {
		c.Limits.Rows = Defaults.Rows
	}
	if c.Limits.Bytes == 0 {
		c.Limits.Bytes = Defaults.Bytes
	}
	if c.Limits.Text == 0 {
		c.Limits.Text = Defaults.Text
	}
	if c.Limits.Timeout == 0 {
		c.Limits.Timeout = Defaults.Timeout
	}
	if c.Limits.Window == 0 {
		c.Limits.Window = Defaults.Window
	}
	if c.Limits.Window < 0 || c.Limits.Rows < 0 || c.Limits.Bytes < 0 || c.Limits.Text < 0 || c.Limits.Timeout < 0 {
		return nil, errors.New("limits must not be negative")
	}
	if _, err := mask.New(c.Masking); err != nil {
		return nil, err
	}
	if c.HTTPServer.Listen == "" {
		c.HTTPServer.Listen = ":8080"
	}
	names, values := map[string]bool{}, map[string]bool{}
	for i, t := range c.HTTPServer.Tokens {
		switch {
		case !sourceName.MatchString(t.Name):
			return nil, fmt.Errorf("http token %d: name %q must be lower case letters, digits, _ and -", i+1, t.Name)
		case names[t.Name]:
			return nil, fmt.Errorf("http token %d: name %q is used twice", i+1, t.Name)
		case len(t.Token) < MinTokenLength:
			return nil, fmt.Errorf("http token %s: shorter than %d characters", t.Name, MinTokenLength)
		case values[t.Token]:
			return nil, fmt.Errorf("http token %s: the same token as another, so the audit log could not tell them apart", t.Name)
		}
		names[t.Name], values[t.Token] = true, true
	}
	seen := map[string]bool{}
	for i, k := range c.Kafka {
		switch {
		case !sourceName.MatchString(k.Name):
			return nil, fmt.Errorf("kafka %d: name %q must be lower case letters, digits, _ and -", i+1, k.Name)
		case seen[k.Name]:
			return nil, fmt.Errorf("kafka %d: name %q is used twice", i+1, k.Name)
		case len(k.Brokers) == 0:
			return nil, fmt.Errorf("kafka %s: brokers is empty", k.Name)
		case k.SASL != nil && !slices.Contains([]string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}, k.SASL.Mechanism):
			return nil, fmt.Errorf("kafka %s: sasl mechanism %q, use PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512", k.Name, k.SASL.Mechanism)
		}
		for _, p := range k.Peek {
			if _, err := path.Match(p, ""); err != nil {
				return nil, fmt.Errorf("kafka %s: peek pattern %q: %w", k.Name, p, err)
			}
		}
		seen[k.Name] = true
	}
	var https []HTTP
	for i := range c.Loki {
		if err := c.Loki[i].check(); err != nil {
			return nil, err
		}
		https = append(https, c.Loki[i].HTTP)
	}
	for i, h := range append(https, c.Tempo...) {
		kind := "loki"
		if i >= len(c.Loki) {
			kind, i = "tempo", i-len(c.Loki)
		}
		u, err := url.Parse(h.URL)
		switch {
		case !sourceName.MatchString(h.Name):
			return nil, fmt.Errorf("%s %d: name %q must be lower case letters, digits, _ and -", kind, i+1, h.Name)
		case seen[h.Name]:
			return nil, fmt.Errorf("%s %d: name %q is used twice", kind, i+1, h.Name)
		case err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "":
			return nil, fmt.Errorf("%s %s: url %q must be http:// or https:// with a host", kind, h.Name, h.URL)
		case h.BearerToken != "" && h.Username != "":
			return nil, fmt.Errorf("%s %s: use bearer_token or username, not both", kind, h.Name)
		}
		seen[h.Name] = true
	}
	tools := map[string]bool{}
	for i, p := range c.Postgres {
		switch {
		case !sourceName.MatchString(p.Name):
			return nil, fmt.Errorf("postgres %d: name %q must be lower case letters, digits, _ and -", i+1, p.Name)
		case seen[p.Name]:
			return nil, fmt.Errorf("postgres %d: name %q is used twice", i+1, p.Name)
		case p.URL == "":
			return nil, fmt.Errorf("postgres %s: url is empty", p.Name)
		case p.MaxScanRows < 0:
			return nil, fmt.Errorf("postgres %s: max_scan_rows must not be negative", p.Name)
		}
		if p.MaxScanRows == 0 {
			c.Postgres[i].MaxScanRows = DefaultMaxScanRows
		}
		for _, q := range p.Queries {
			if err := q.check(tools); err != nil {
				return nil, fmt.Errorf("postgres %s: %w", p.Name, err)
			}
		}
		seen[p.Name] = true
	}
	for i, m := range c.MongoDB {
		switch {
		case !sourceName.MatchString(m.Name):
			return nil, fmt.Errorf("mongodb %d: name %q must be lower case letters, digits, _ and -", i+1, m.Name)
		case seen[m.Name]:
			return nil, fmt.Errorf("mongodb %d: name %q is used twice", i+1, m.Name)
		case !strings.HasPrefix(m.URI, "mongodb://") && !strings.HasPrefix(m.URI, "mongodb+srv://"):
			return nil, fmt.Errorf("mongodb %s: uri must start with mongodb:// or mongodb+srv://", m.Name)
		case m.MaxScanDocs < 0:
			return nil, fmt.Errorf("mongodb %s: max_scan_docs must not be negative", m.Name)
		}
		if m.MaxScanDocs == 0 {
			c.MongoDB[i].MaxScanDocs = DefaultMaxScanRows
		}
		for _, q := range m.Queries {
			if err := q.check(tools); err != nil {
				return nil, fmt.Errorf("mongodb %s: %w", m.Name, err)
			}
		}
		seen[m.Name] = true
	}
	return c, nil
}
