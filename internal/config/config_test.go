package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func env(vars map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v, ok := vars[name]
		return v, ok
	}
}

func TestEmptyFileGetsDefaults(t *testing.T) {
	c, err := Parse(nil, env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.Limits != Defaults {
		t.Fatalf("limits %+v, want %+v", c.Limits, Defaults)
	}
	if c.Audit.File != "" {
		t.Fatalf("audit file %q, want stderr", c.Audit.File)
	}
}

func TestValues(t *testing.T) {
	c, err := Parse([]byte(`
audit:
  file: ${LOG_DIR}/calls.jsonl
limits:
  rows: 20
  timeout: 3s
`), env(map[string]string{"LOG_DIR": "/var/log/incident-mcp"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Audit.File != "/var/log/incident-mcp/calls.jsonl" {
		t.Fatalf("audit file %q", c.Audit.File)
	}
	if c.Limits.Rows != 20 || c.Limits.Timeout != Duration(3*time.Second) || c.Limits.Bytes != Defaults.Bytes {
		t.Fatalf("limits %+v", c.Limits)
	}
}

func TestPostgres(t *testing.T) {
	c, err := Parse([]byte(`
postgres:
  - name: orders
    url: postgres://incident_ro:${PG_PASSWORD}@db:5432/orders
`), env(map[string]string{"PG_PASSWORD": "s3cret"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Postgres) != 1 || c.Postgres[0].URL != "postgres://incident_ro:s3cret@db:5432/orders" {
		t.Fatalf("postgres %+v", c.Postgres)
	}
}

func TestKafka(t *testing.T) {
	c, err := Parse([]byte(`
kafka:
  - name: events
    brokers: [kafka-1:9092, kafka-2:9092]
    tls: true
    sasl:
      mechanism: SCRAM-SHA-512
      username: incident-ro
      password: ${KAFKA_PASSWORD}
    peek: ["*.dlq"]
`), env(map[string]string{"KAFKA_PASSWORD": "s3cret"}))
	if err != nil {
		t.Fatal(err)
	}
	k := c.Kafka[0]
	if len(k.Brokers) != 2 || !k.TLS || k.SASL.Password != "s3cret" || k.Peek[0] != "*.dlq" {
		t.Fatalf("kafka %+v", k)
	}
}

func TestLokiAndTempo(t *testing.T) {
	c, err := Parse([]byte(`
loki:
  - name: logs
    url: https://gateway.internal/loki
    tenant: prod
    bearer_token: ${LOKI_TOKEN}
tempo:
  - name: traces
    url: http://tempo:3200
limits:
  window: 30m
`), env(map[string]string{"LOKI_TOKEN": "t0k"}))
	if err != nil {
		t.Fatal(err)
	}
	l := c.Loki[0]
	if l.Name != "logs" || l.Tenant != "prod" || l.BearerToken != "t0k" || l.Selector != `{service_name=~".+"}` {
		t.Fatalf("loki %+v", l)
	}
	if l.Text != "full" {
		t.Fatalf("text %q, want full by default", l.Text)
	}
	if c.Tempo[0].URL != "http://tempo:3200" || c.Limits.Window != Duration(30*time.Minute) {
		t.Fatalf("tempo %+v, limits %+v", c.Tempo, c.Limits)
	}
}

func TestHTTPServer(t *testing.T) {
	c, err := Parse([]byte(`
http:
  tokens:
    - name: oncall-claude
      token: ${TOKEN}
`), env(map[string]string{"TOKEN": "0123456789abcdef0123456789abcdef"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.HTTPServer.Listen != ":8080" || c.HTTPServer.Tokens[0].Name != "oncall-claude" {
		t.Fatalf("http %+v", c.HTTPServer)
	}
}

func TestMasking(t *testing.T) {
	c, err := Parse([]byte(`
masking:
  keys: [customer_ref]
  patterns:
    - name: account
      regexp: 'ACC-\d{8}'
`), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Masking.Keys) != 1 || c.Masking.Patterns[0].Regexp != `ACC-\d{8}` {
		t.Fatalf("masking %+v", c.Masking)
	}
}

func TestErrors(t *testing.T) {
	for name, tc := range map[string]struct{ yaml, want string }{
		"unset variable":    {"audit:\n  file: ${NOPE}\n", "NOPE"},
		"unknown field":     {"limits:\n  row: 5\n", "row"},
		"bad duration":      {"limits:\n  timeout: soon\n", "not a duration"},
		"negative limit":    {"limits:\n  rows: -1\n", "negative"},
		"unknown section":   {"mysql:\n  dsn: x\n", "mysql"},
		"no source name":    {"postgres:\n  - url: postgres://x\n", "name"},
		"same name twice":   {"postgres:\n  - {name: a, url: postgres://x}\n  - {name: a, url: postgres://y}\n", "used twice"},
		"empty url":         {"postgres:\n  - name: a\n", "url is empty"},
		"no brokers":        {"kafka:\n  - name: events\n", "brokers is empty"},
		"bad mechanism":     {"kafka:\n  - name: events\n    brokers: [k:9092]\n    sasl: {mechanism: GSSAPI}\n", "GSSAPI"},
		"bad peek":          {"kafka:\n  - name: events\n    brokers: [k:9092]\n    peek: ['[']\n", "peek pattern"},
		"name across kinds": {"kafka:\n  - {name: a, brokers: [k:9092]}\npostgres:\n  - {name: a, url: postgres://x}\n", "used twice"},
		"loki url":          {"loki:\n  - {name: logs, url: 'loki:3100'}\n", "must be http"},
		"tempo name":        {"tempo:\n  - {name: Traces, url: 'http://tempo:3200'}\n", "tempo 1"},
		"two auths":         {"loki:\n  - {name: logs, url: 'http://l', bearer_token: t, username: u}\n", "not both"},
		"negative window":   {"limits:\n  window: -1h\n", "negative"},
		"short token":       {"http:\n  tokens:\n    - {name: oncall, token: abc}\n", "shorter than 32"},
		"same token":        {"http:\n  tokens:\n    - {name: a, token: 0123456789abcdef0123456789abcdef}\n    - {name: b, token: 0123456789abcdef0123456789abcdef}\n", "same token"},
		"text mode":         {"loki:\n  - {name: logs, url: 'http://l', text: words}\n", "full or template"},
		"keep without mode": {"loki:\n  - {name: logs, url: 'http://l', keep_keys: [ref]}\n", "only with text: template"},
		"bad keep key":      {"loki:\n  - {name: logs, url: 'http://l', text: template, keep_keys: ['[']}\n", "keep_keys pattern"},
		"two words":         {"loki:\n  - {name: logs, url: 'http://l', text: template, allow_words: ['New York']}\n", "one word"},
		"bad pattern":       {"masking:\n  patterns:\n    - name: acc\n      regexp: '('\n", "masking pattern acc"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml), env(nil))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v, want one that mentions %q", err, tc.want)
			}
		})
	}
}

// The example in docs/config.md is a valid configuration.
func TestDocsExample(t *testing.T) {
	doc, err := os.ReadFile("../../docs/config.md")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(string(doc), "```yaml\n")
	example, _, _ := strings.Cut(rest, "```")
	env := func(string) (string, bool) { return strings.Repeat("s", MinTokenLength), true }
	c, err := Parse([]byte(example), env)
	if err != nil {
		t.Fatal(err)
	}
	if c.Limits != Defaults || len(c.Postgres)+len(c.Kafka)+len(c.MongoDB)+len(c.Loki)+len(c.Tempo) != 5 || len(c.HTTPServer.Tokens) != 1 ||
		len(c.Postgres[0].Queries) != 1 || len(c.MongoDB[0].Queries) != 1 {
		t.Fatalf("%+v", c)
	}
}

func TestMongoDB(t *testing.T) {
	c, err := Parse([]byte("mongodb:\n  - name: carts\n    uri: mongodb://ro:${P}@db/?authSource=admin\n"), func(string) (string, bool) { return "pw", true })
	if err != nil || len(c.MongoDB) != 1 || c.MongoDB[0].URI != "mongodb://ro:pw@db/?authSource=admin" {
		t.Fatalf("%+v %v", c, err)
	}
	for yaml, want := range map[string]string{
		"mongodb:\n  - {name: carts, uri: 'postgres://x'}\n":                                                   "must start with mongodb://",
		"mongodb:\n  - {name: Carts, uri: 'mongodb://x'}\n":                                                    "lower case",
		"postgres:\n  - {name: carts, url: 'postgres://x'}\nmongodb:\n  - {name: carts, uri: 'mongodb://x'}\n": "used twice",
	} {
		if _, err := Parse([]byte(yaml), func(string) (string, bool) { return "", true }); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v", yaml, err)
		}
	}
}

func TestQueries(t *testing.T) {
	const ok = `postgres:
  - name: orders
    url: postgres://x
    queries:
      - name: find_order
        description: An order by id.
        sql: SELECT id FROM orders WHERE id = $1
        params:
          - {name: order_id, type: int}
          - {name: ref, type: string, pattern: '^ord_[a-z0-9]+$'}
`
	c, err := Parse([]byte(ok), nil)
	if err != nil || c.Postgres[0].MaxScanRows != DefaultMaxScanRows || len(c.Postgres[0].Queries[0].Params) != 2 {
		t.Fatalf("%+v %v", c, err)
	}
	q := func(s string) string {
		return "postgres:\n  - name: orders\n    url: postgres://x\n    queries:\n      - " + s + "\n"
	}
	for yaml, want := range map[string]string{
		q("{name: pg_mine, description: x, sql: SELECT 1}"):                                             "taken by built-in tools",
		q("{name: sources, description: x, sql: SELECT 1}"):                                             "taken by built-in tools",
		q("{name: Find, description: x, sql: SELECT 1}"):                                                "lower case",
		q("{name: find, sql: SELECT 1}"):                                                                "description is empty",
		q("{name: find, description: x}"):                                                               "sql is empty",
		q("{name: find, description: x, sql: x, params: [{name: a, type: date}]}"):                      `type "date"`,
		q("{name: find, description: x, sql: x, params: [{name: a, type: int, pattern: x}]}"):           "strings only",
		q("{name: find, description: x, sql: x, params: [{name: a, type: string, pattern: '(' }]}"):     "pattern",
		q("{name: find, description: x, sql: x, params: [{name: a, type: int}, {name: a, type: int}]}"): "declared twice",
		q("{name: find, description: x, sql: x}\n      - {name: find, description: x, sql: x}"):         "used twice",
		"postgres:\n  - {name: orders, url: 'postgres://x', max_scan_rows: -1}\n":                       "max_scan_rows",
	} {
		if _, err := Parse([]byte(yaml), nil); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", yaml, err, want)
		}
	}
}

func TestMongoQueries(t *testing.T) {
	const ok = `mongodb:
  - name: carts
    uri: mongodb://x
    queries:
      - name: cart_events
        description: Events of a cart, oldest first.
        database: shop
        collection: events
        filter: {cart_id: {$param: cart_id}}
        sort: {at: 1, _id: 1}
        params: [{name: cart_id, type: objectid}]
`
	c, err := Parse([]byte(ok), nil)
	if err != nil || c.MongoDB[0].MaxScanDocs != DefaultMaxScanRows || c.MongoDB[0].Queries[0].Sort.Content[0].Value != "at" {
		t.Fatalf("%+v %v", c, err)
	}
	q := func(s string) string {
		return "mongodb:\n  - name: carts\n    uri: mongodb://x\n    queries:\n      - " + s + "\n"
	}
	for yaml, want := range map[string]string{
		q("{name: a, description: x, database: d, filter: {}}"):                                                                                  "database and collection",
		q("{name: a, description: x, database: d, collection: c}"):                                                                               "give filter",
		q("{name: a, description: x, database: d, collection: c, filter: {}, pipeline: []}"):                                                     "give filter",
		q("{name: a, description: x, database: d, collection: c, pipeline: {a: 1}}"):                                                             "list of stages",
		q("{name: a, description: x, database: d, collection: c, filter: [1]}"):                                                                  "are maps",
		q("{name: mongo_a, description: x, database: d, collection: c, filter: {}}"):                                                             "taken by built-in",
		"postgres:\n  - name: o\n    url: postgres://x\n    queries: [{name: a, description: x, sql: x, params: [{name: p, type: objectid}]}]\n": `type "objectid"`,
	} {
		if _, err := Parse([]byte(yaml), nil); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", yaml, err, want)
		}
	}
	both := "postgres:\n  - name: o\n    url: postgres://x\n    queries: [{name: a, description: x, sql: x}]\nmongodb:\n  - name: m\n    uri: mongodb://x\n    queries: [{name: a, description: x, database: d, collection: c, filter: {}}]\n"
	if _, err := Parse([]byte(both), nil); err == nil || !strings.Contains(err.Error(), "used twice") {
		t.Errorf("same name in postgres and mongodb: %v", err)
	}
}

func TestLokiTemplate(t *testing.T) {
	c, err := Parse([]byte("loki:\n  - {name: logs, url: 'http://l', text: template, keep_keys: ['order_*'], allow_words: [Stripe]}\n"), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if l := c.Loki[0]; l.Text != "template" || l.KeepKeys[0] != "order_*" || l.AllowWords[0] != "Stripe" {
		t.Fatalf("loki %+v", l)
	}
}
