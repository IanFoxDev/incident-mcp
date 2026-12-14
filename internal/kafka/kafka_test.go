package kafka

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// lab is a cluster with an orders topic, its dead letter topic and a consumer
// group that is behind. It is INCIDENT_MCP_TEST_KAFKA when set, as in CI, and an
// in-memory kfake cluster otherwise, so these tests never skip.
type lab struct {
	t       *testing.T
	brokers []string
	orders  string
	dlq     string
	group   string
	prod    *kgo.Client
	adm     *kadm.Client
}

func newLab(t *testing.T) *lab {
	t.Helper()
	brokers := strings.Split(os.Getenv("INCIDENT_MCP_TEST_KAFKA"), ",")
	if brokers[0] == "" {
		c, err := kfake.NewCluster(kfake.NumBrokers(1))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		brokers = c.ListenAddrs()
	}
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	id := hex.EncodeToString(b)
	l := &lab{t: t, brokers: brokers, orders: "orders-" + id, dlq: "orders-" + id + ".dlq", group: "billing-" + id}
	prod, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	l.prod, l.adm = prod, kadm.NewClient(prod)
	ctx := t.Context()
	if _, err := l.adm.CreateTopic(ctx, 3, 1, nil, l.orders); err != nil {
		t.Fatal(err)
	}
	if _, err := l.adm.CreateTopic(ctx, 1, 1, nil, l.dlq); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = l.adm.DeleteTopics(context.Background(), l.orders, l.dlq) })

	// 10 orders in each partition; the group has committed 7 of each.
	for i := range 30 {
		l.produce(&kgo.Record{
			Topic: l.orders, Partition: int32(i % 3), Key: fmt.Appendf(nil, "order-%d", i),
			Value:   fmt.Appendf(nil, `{"order":%d,"email":"customer%d@example.com"}`, i, i),
			Headers: []kgo.RecordHeader{{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")}},
		})
	}
	offsets := kadm.Offsets{}
	for p := range int32(3) {
		offsets.Add(kadm.Offset{Topic: l.orders, Partition: p, At: 7, LeaderEpoch: -1})
	}
	if resp, err := l.adm.CommitOffsets(ctx, l.group, offsets); err != nil || resp.Error() != nil {
		t.Fatal(err, resp.Error())
	}

	base := time.Now().Add(-time.Minute)
	for i, v := range []string{
		`{"order":1,"card_number":"4111111111111111","error":"amount is missing"}`,
		`declined card 5555 5555 5555 4444 for jane@example.com`,
		`{"order":3,"customer":{"email":"john@example.com","city":"Limassol"},"note":"call +357 99 123456"}`,
	} {
		l.produce(&kgo.Record{
			Topic: l.dlq, Value: []byte(v), Timestamp: base.Add(time.Duration(i) * time.Second),
			Headers: []kgo.RecordHeader{{Key: "error", Value: []byte("schema mismatch")}, {Key: "Authorization", Value: []byte("Bearer abc")}},
		})
	}
	return l
}

func (l *lab) produce(rs ...*kgo.Record) {
	l.t.Helper()
	if err := l.prod.ProduceSync(context.Background(), rs...).FirstErr(); err != nil {
		l.t.Fatal(err)
	}
}

// trace is what a tool could leave on the broker: the groups and the offsets
// committed by each.
func (l *lab) trace() map[string]kadm.Offsets {
	l.t.Helper()
	groups, err := l.adm.ListGroups(context.Background())
	if err != nil {
		l.t.Fatal(err)
	}
	out := map[string]kadm.Offsets{}
	for _, g := range groups.Groups() {
		resp, err := l.adm.FetchOffsets(context.Background(), g)
		if err != nil {
			l.t.Fatal(err)
		}
		out[g] = resp.Offsets()
	}
	return out
}

func serve(t *testing.T, l *lab) (*mcp.ClientSession, *Cluster) {
	t.Helper()
	c, err := Open(t.Context(), config.Kafka{Name: "events", Brokers: l.brokers, Peek: []string{"*.dlq"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	m, err := mask.New(mask.Rules{})
	if err != nil {
		t.Fatal(err)
	}
	s := server.New("test", config.Defaults, audit.New(&bytes.Buffer{}), m, nil)
	Register(s, []*Cluster{c})
	st, ct := mcp.NewInMemoryTransports()
	ss, err := s.MCP().Connect(t.Context(), st, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(t.Context(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs, c
}

func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any, out any) string {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	var text string
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			text += tc.Text
		}
	}
	if res.IsError {
		return text
	}
	if err := json.Unmarshal([]byte(text), out); err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return ""
}

func TestTools(t *testing.T) {
	l := newLab(t)
	cs, c := serve(t, l)
	if !strings.Contains(c.Checks()[0], "connected to cluster") {
		t.Fatalf("checks %q", c.Checks())
	}
	// Neither the test broker nor kfake has an authorizer, so the principal may
	// do anything and sources says so.
	if n := strings.Join(c.Notes(), "\n"); !strings.Contains(n, "allows this principal to write, delete or alter") {
		t.Errorf("notes %q", c.Notes())
	}
	before := l.trace()

	var topics TopicsResult
	if e := call(t, cs, "kafka_topics", map[string]any{"pattern": "*" + strings.TrimPrefix(l.orders, "orders") + "*"}, &topics); e != "" {
		t.Fatal(e)
	}
	if len(topics.Topics) != 2 || topics.Topics[0].Name != l.orders || topics.Topics[0].Partitions != 3 ||
		topics.Topics[0].Messages != 30 || topics.Topics[1].Messages != 3 || topics.Topics[0].ReplicationFactor != 1 {
		t.Fatalf("topics %+v", topics)
	}

	var all LagResult
	if e := call(t, cs, "kafka_lag", map[string]any{"window_seconds": 0}, &all); e != "" {
		t.Fatal(e)
	}
	found := false
	for _, g := range all.Groups {
		if g.Group == l.group {
			found = g.Lag == 9 && g.State == "Empty" && len(g.Topics) == 1
		}
	}
	if !found || all.Partitions != nil {
		t.Fatalf("all groups %+v", all)
	}

	// Two orders reach each partition between the measurements.
	go func() {
		time.Sleep(200 * time.Millisecond)
		for i := range 6 {
			l.produce(&kgo.Record{Topic: l.orders, Partition: int32(i % 3), Value: []byte("{}")})
		}
	}()
	var lag LagResult
	if e := call(t, cs, "kafka_lag", map[string]any{"group": l.group, "window_seconds": 1}, &lag); e != "" {
		t.Fatal(e)
	}
	g := lag.Groups[0]
	if g.Lag != 15 || g.LagChange != 6 || g.ProducedPerSecond != 6 || g.ConsumedPerSecond != 0 || len(lag.Partitions) != 3 {
		t.Fatalf("lag %+v", lag)
	}
	if p := lag.Partitions[0]; p.Committed != 7 || p.End != 12 || p.Lag != 5 || p.LagChange != 2 {
		t.Fatalf("partition %+v", p)
	}
	if e := call(t, cs, "kafka_lag", map[string]any{"group": "nobody", "window_seconds": 0}, &lag); !strings.Contains(e, `no consumer group "nobody"`) {
		t.Errorf("unknown group: %q", e)
	}

	var peek PeekResult
	if e := call(t, cs, "kafka_peek", map[string]any{"topic": l.dlq, "limit": 2}, &peek); e != "" {
		t.Fatal(e)
	}
	if len(peek.Messages) != 2 || peek.Messages[0].Offset != 2 || peek.Messages[1].Offset != 1 {
		t.Fatalf("peek %+v", peek)
	}
	newest := peek.Messages[0]
	if newest.Headers["error"] != "schema mismatch" || newest.Headers["Authorization"] != "[masked:authorization]" {
		t.Errorf("headers %v", newest.Headers)
	}
	if body, ok := newest.Body.(map[string]any); !ok || body["customer"].(map[string]any)["city"] != "Limassol" {
		t.Errorf("body %v", newest.Body)
	}
	raw, _ := json.Marshal(peek)
	for _, leak := range []string{"john@", "jane@", "5555", "Bearer"} {
		if strings.Contains(string(raw), leak) {
			t.Errorf("peek shows %q: %s", leak, raw)
		}
	}
	if e := call(t, cs, "kafka_peek", map[string]any{"topic": l.dlq, "limit": 50}, &peek); e != "" || len(peek.Messages) != 3 {
		t.Fatalf("all of the dead letter topic: %q %+v", e, peek)
	}
	if !strings.Contains(string(mustJSON(peek.Messages[2].Body)), `"card_number":"[masked:card_number]"`) {
		t.Errorf("oldest body %v", peek.Messages[2].Body)
	}
	if e := call(t, cs, "kafka_peek", map[string]any{"topic": l.orders}, &peek); !strings.Contains(e, "not one kafka_peek may read") {
		t.Errorf("topic outside peek: %q", e)
	}

	if after := l.trace(); !reflect.DeepEqual(before, after) {
		t.Errorf("groups or offsets changed:\nbefore %v\nafter  %v", before, after)
	}
	if err := c.guard.err(); err != nil {
		t.Fatal(err)
	}
}

// snapshotOf calls incident_snapshot and returns the part of kind as JSON.
func snapshotOf(t *testing.T, cs *mcp.ClientSession, args map[string]any, kind string) json.RawMessage {
	t.Helper()
	var r struct {
		Parts []struct {
			Kind  string
			Error string
			Data  json.RawMessage
		}
	}
	if e := call(t, cs, "incident_snapshot", args, &r); e != "" {
		t.Fatal(e)
	}
	for _, p := range r.Parts {
		if p.Kind == kind {
			if p.Error != "" {
				t.Fatalf("%s part: %s", kind, p.Error)
			}
			return p.Data
		}
	}
	return nil
}

func TestSnapshot(t *testing.T) {
	l := newLab(t)
	cs, _ := serve(t, l)
	var s Snapshot
	if err := json.Unmarshal(snapshotOf(t, cs, nil, "kafka"), &s); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, g := range s.Lagging {
		found = found || g.Group == l.group && g.Lag == 9
	}
	if !found || len(s.Unhealthy) != 0 || s.Checked < 2 {
		t.Fatalf("snapshot %+v", s)
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// TestGuard sends a request that is not a read through the cluster's client, as a
// bug would, and checks that the tools stop answering.
func TestGuard(t *testing.T) {
	l := newLab(t)
	cs, c := serve(t, l)
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic, topic.NumPartitions, topic.ReplicationFactor = "never-"+l.group, 1, 1
	req.Topics = append(req.Topics, topic)
	req.ValidateOnly = true
	_, _ = req.RequestWith(t.Context(), c.cl)

	var topics TopicsResult
	if e := call(t, cs, "kafka_topics", nil, &topics); !strings.Contains(e, "not reads (CreateTopics)") {
		t.Fatalf("after a write: %q", e)
	}
}

func TestOpenFailsWithoutBrokers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := Open(ctx, config.Kafka{Name: "events", Brokers: []string{"127.0.0.1:1"}}); err == nil || !strings.Contains(err.Error(), "kafka events") {
		t.Fatalf("error %v", err)
	}
}
