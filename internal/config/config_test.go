package config

import (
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
