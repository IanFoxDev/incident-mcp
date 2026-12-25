package loki

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ianfoxdev/incident-mcp/internal/config"
)

func TestTemplateText(t *testing.T) {
	s := newShape(nil, []string{"Stripe"})
	for in, want := range map[string]string{
		"charge declined for Maria Lopez, card expired": "charge declined for <w> <w>, card expired",
		"Order created": "Order created",
		"connection to PostgreSQL refused after 3 tries":               "connection to PostgreSQL refused after <n> tries",
		`user "maria.lopez" not found`:                                 "user <s> not found",
		"can't charge: provider said 'Ana Silva' is blocked":           "can't charge: provider said <s> is blocked",
		"Stripe returned 402 Payment Required":                         "Stripe returned <n> Payment Required",
		"payout to Jos\u00e9 N\u00fa\u00f1ez failed: ETIMEDOUT":        "payout to <w> <w> failed: ETIMEDOUT",
		"ValidationError: amount must be positive":                     "ValidationError: amount must be positive",
		"refund for order 9f86d081-884c-4d63-a6e1-6a4f9e0bc2b0 by Tom": "refund for order <uuid> by <w>",
	} {
		if got := s.text(in); got != want {
			t.Errorf("text(%q)\n got %q\nwant %q", in, got, want)
		}
	}
}

func TestTemplateLine(t *testing.T) {
	s := newShape([]string{"psp"}, nil)
	var slog map[string]any
	_ = json.Unmarshal([]byte(`{"time":"2026-12-25T10:00:00Z","level":"ERROR","msg":"charge declined for Maria Lopez",
		"customer":"Maria Lopez","address":{"street":"12 Rose Lane","city":"Limassol"},"tags":["vip","Maria"],
		"order_id":"ord_8f3a","traceId":"4bf92f35","amount_cents":1250,"retry":false,"psp":"acme","email":"[masked:email]",
		"error":"card of Maria expired"}`), &slog)
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s.line(slog))
	got := strings.TrimSpace(b.String())
	want := `{"address":{"city":"<v>","street":"<v>"},"amount_cents":1250,"customer":"<v>","email":"[masked:email]",` +
		`"error":"card of <w> expired","level":"ERROR","msg":"charge declined for <w> <w>","order_id":"ord_8f3a","psp":"acme",` +
		`"retry":false,"tags":["<v>","<v>"],"time":"2026-12-25T10:00:00Z","traceId":"4bf92f35"}`
	if got != want {
		t.Errorf("slog line\n got %s\nwant %s", got, want)
	}

	logfmt := `level=error msg="payout to Ana Silva failed" payee="Ana Silva" took_ms=812 order_id=43 ok=false note=`
	if got, want := s.line(logfmt), `level=error msg="payout to <w> <w> failed" payee=<v> took_ms=812 order_id=43 ok=false note=<v>`; got != want {
		t.Errorf("logfmt line\n got %s\nwant %s", got, want)
	}
	if got, want := s.line("Dec 25 10:00 refund approved for Tom Hardy"), "Dec <n> <n>:<n> refund approved for <w> <w>"; got != want {
		t.Errorf("plain line\n got %s\nwant %s", got, want)
	}

	labels := s.labels(map[string]string{"service_name": "billing", "customer": "Maria", "detected_level": "error", "partition": "3"})
	if labels["service_name"] != "billing" || labels["customer"] != "<v>" || labels["detected_level"] != "error" || labels["partition"] != "3" {
		t.Errorf("labels %v", labels)
	}
}

func TestLineFilters(t *testing.T) {
	for _, q := range []string{
		`{service_name="orders"}`,
		`{service_name=~"orders|billing", env!="dev"} |= "timeout" != "retry"`,
		`{job="x"} |~ "(?i)fail(ed)?" or "panic" !~ ` + "`debug`",
		`{app="a}b"} |= "x \" | json"`,
	} {
		if err := lineFilters(q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		`{service_name="orders"} | json`,
		`{service_name="orders"} |= "x" | logfmt | line_format "{{.customer}}"`,
		`{service_name="orders"} | json level="customer"`,
		`{service_name="orders"} | label_format service_name=customer`,
		`{service_name="orders"} |= "x" | pattern "<_> <name>"`,
		`sum(count_over_time({service_name="orders"}[5m]))`,
		`{service_name="orders"`,
		`{service_name="orders"} |= "unterminated`,
	} {
		if err := lineFilters(q); err == nil {
			t.Errorf("%s: passed", q)
		}
	}
}

// A store with text: template sends no name of the lines it reads, in any tool.
func TestTemplateStore(t *testing.T) {
	answer := `{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"billing","customer":"Maria Lopez"},
		"values":[["1797274742728569000","{\"level\":\"error\",\"msg\":\"charge declined for Maria Lopez\",\"customer\":\"Maria Lopez\",\"order_id\":42}"],
		["1797274742728568000","level=error msg=\"charge declined for Ana Silva\" customer=\"Ana Silva\" order_id=43"],
		["1797274742728567000","{\"level\":\"error\",\"msg\":\"order rejected: amount is not a number: \\\"twelve\\\"\"}"]]}]}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == pathBuild {
			_, _ = w.Write([]byte(`{"version":"3.7.11"}`))
			return
		}
		_, _ = w.Write([]byte(answer))
	}))
	t.Cleanup(srv.Close)
	cs := serveStore(t, config.Loki{HTTP: config.HTTP{Name: "logs", URL: srv.URL}, Selector: `{service_name=~".+"}`, Text: "template"})

	var q QueryResult
	if e := call(t, cs, "logs_query", map[string]any{"query": `{service_name="billing"} |= "declined"`}, &q); e != "" {
		t.Fatal(e)
	}
	var e ErrorsResult
	if m := call(t, cs, "logs_errors", map[string]any{}, &e); m != "" {
		t.Fatal(m)
	}
	var snap map[string]any
	if m := call(t, cs, "incident_snapshot", map[string]any{"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"}, &snap); m != "" {
		t.Fatal(m)
	}
	for name, v := range map[string]any{"logs_query": q, "logs_errors": e, "incident_snapshot": snap} {
		b, _ := json.Marshal(v)
		for _, who := range []string{"Maria", "Lopez", "Ana", "Silva", "twelve"} {
			if strings.Contains(string(b), who) {
				t.Errorf("%s returns %q: %s", name, who, b)
			}
		}
	}
	if len(e.Groups) != 2 || e.Groups[0].Template != "charge declined for <w> <w>" || e.Groups[0].Count != 2 ||
		e.Groups[1].Template != "order rejected: amount is not a number: <s>" {
		t.Errorf("groups %+v: want the declines in one group and the quoted value out", e.Groups)
	}
	if !strings.Contains(call(t, cs, "logs_query", map[string]any{"query": `{service_name="billing"} | json`}, nil), "line filters") {
		t.Error("a parser stage passed")
	}
}
