package kafka

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// Register adds the Kafka tools for clusters. With no clusters it adds none;
// kafka_peek is added when a cluster lists topics it may read.
func Register(s *server.Server, clusters []*Cluster) {
	if len(clusters) == 0 {
		return
	}
	t := &tools{s: s, clusters: clusters}
	var names []string
	peek := false
	for _, c := range clusters {
		names = append(names, c.Name)
		peek = peek || len(c.peek) > 0
	}
	src := " Clusters: " + strings.Join(names, ", ") + "."
	server.Add(s, &mcp.Tool{
		Name: "kafka_topics",
		Description: "Topics with their partitions, replication, partitions that are under-replicated or have no leader, " +
			"and how many messages they hold. Internal topics are shown only when the pattern asks for them." + src,
	}, t.topics)
	server.Add(s, &mcp.Tool{
		Name: "kafka_lag",
		Description: "Consumer group lag, measured twice window_seconds apart: lag, how it changed, how fast the group " +
			"consumes and how fast the topics grow. Without group, every group with its total; with group, also each " +
			"partition and the member that has it." + src,
	}, t.lag)
	if peek {
		server.Add(s, &mcp.Tool{
			Name: "kafka_peek",
			Description: "The last messages of a topic the configuration allows, such as a dead letter topic, newest " +
				"first: partition, offset, time, key, headers and body, with personal and card data masked. Reads without " +
				"a consumer group and commits nothing." + src,
		}, t.peekMessages)
	}
	for _, c := range clusters {
		s.AddPart(server.Part{Source: c.Name, Kind: "kafka", Read: func(ctx context.Context, _ server.Window) (any, error) {
			return t.snapshot(ctx, c.Name)
		}})
	}
}

// Snapshot is what incident_snapshot shows of a cluster, as it is now.
type Snapshot struct {
	// Lagging are the 10 groups furthest behind, measured once.
	Lagging []GroupLag `json:"lagging"`
	// Unhealthy are topics with under-replicated or leaderless partitions, of
	// the first Checked topics.
	Unhealthy []Topic `json:"unhealthy"`
	Checked   int     `json:"topics_checked"`
}

// Rows is the number of groups and topics.
func (s Snapshot) Rows() int { return len(s.Lagging) + len(s.Unhealthy) }

// Masked is zero: names only.
func (Snapshot) Masked() int { return 0 }

func (t *tools) snapshot(ctx context.Context, source string) (Snapshot, error) {
	once := 0.0
	lag, err := t.lag(ctx, LagInput{Source: source, WindowSeconds: &once})
	if err != nil {
		return Snapshot{}, err
	}
	topics, err := t.topics(ctx, TopicsInput{Source: source})
	if err != nil {
		return Snapshot{}, err
	}
	s := Snapshot{Lagging: []GroupLag{}, Unhealthy: []Topic{}, Checked: len(topics.Topics)}
	for _, g := range lag.Groups {
		if g.Lag > 0 && len(s.Lagging) < 10 {
			s.Lagging = append(s.Lagging, g)
		}
	}
	for _, tp := range topics.Topics {
		if tp.UnderReplicated > 0 || tp.Offline > 0 || tp.Error != "" {
			s.Unhealthy = append(s.Unhealthy, tp)
		}
	}
	return s, nil
}

type tools struct {
	s        *server.Server
	clusters []*Cluster
}

func (t *tools) cluster(name string) (*Cluster, error) {
	var names []string
	for _, c := range t.clusters {
		names = append(names, c.Name)
	}
	if name == "" {
		if len(t.clusters) == 1 {
			return t.clusters[0], t.clusters[0].guard.err()
		}
		return nil, fmt.Errorf("more than one cluster is configured: pass source, one of %s", strings.Join(names, ", "))
	}
	for _, c := range t.clusters {
		if c.Name == name {
			return c, c.guard.err()
		}
	}
	return nil, fmt.Errorf("no cluster %q: pass one of %s", name, strings.Join(names, ", "))
}

func (t *tools) rows(asked int) int {
	if asked <= 0 || asked > t.s.Limits().Rows {
		return t.s.Limits().Rows
	}
	return asked
}

// Topic is a topic and its health.
type Topic struct {
	Name              string `json:"name"`
	Partitions        int    `json:"partitions"`
	ReplicationFactor int    `json:"replication_factor"`
	// UnderReplicated are partitions with fewer in-sync replicas than replicas.
	UnderReplicated int `json:"under_replicated,omitempty"`
	// Offline are partitions with no leader: nothing can be written to or read
	// from them.
	Offline int `json:"offline,omitempty"`
	// Messages is end offsets minus start offsets over all partitions: what the
	// topic holds, counting compacted gaps and transaction markers.
	Messages int64  `json:"messages"`
	Error    string `json:"error,omitempty"`
}

// TopicsInput filters topics.
type TopicsInput struct {
	Source  string `json:"source,omitempty" jsonschema:"cluster name; may be left out when only one is configured"`
	Pattern string `json:"pattern,omitempty" jsonschema:"glob such as orders.* or *.dlq; all topics when left out"`
}

// TopicsResult is the answer of kafka_topics.
type TopicsResult struct {
	Source string  `json:"source"`
	Topics []Topic `json:"topics"`
	More   int     `json:"more,omitempty"`
}

// Rows is the number of topics.
func (r TopicsResult) Rows() int { return len(r.Topics) }

// Masked is zero: topic names are not data.
func (TopicsResult) Masked() int { return 0 }

func (t *tools) topics(ctx context.Context, in TopicsInput) (TopicsResult, error) {
	c, err := t.cluster(in.Source)
	if err != nil {
		return TopicsResult{}, err
	}
	if in.Pattern != "" {
		if _, err := path.Match(in.Pattern, ""); err != nil {
			return TopicsResult{}, fmt.Errorf("pattern %q: %w", in.Pattern, err)
		}
	}
	details, err := c.adm.ListTopicsWithInternal(ctx)
	if err != nil {
		return TopicsResult{}, err
	}
	var names []string
	for _, d := range details.Sorted() {
		match := in.Pattern == "" && !d.IsInternal
		if in.Pattern != "" {
			match, _ = path.Match(in.Pattern, d.Topic)
		}
		if match {
			names = append(names, d.Topic)
		}
	}
	r := TopicsResult{Source: c.Name, Topics: []Topic{}}
	if len(names) == 0 {
		return r, c.guard.err()
	}
	names, r.More = server.Cut(names, t.s.Limits().Rows)
	starts, err := c.adm.ListStartOffsets(ctx, names...)
	if err != nil {
		return r, err
	}
	ends, err := c.adm.ListEndOffsets(ctx, names...)
	if err != nil {
		return r, err
	}
	for _, name := range names {
		d := details[name]
		tp := Topic{Name: name, Partitions: len(d.Partitions)}
		if d.Err != nil {
			tp.Error = d.Err.Error()
		}
		for _, p := range d.Partitions {
			tp.ReplicationFactor = max(tp.ReplicationFactor, len(p.Replicas))
			if len(p.ISR) < len(p.Replicas) {
				tp.UnderReplicated++
			}
			if p.Leader < 0 {
				tp.Offline++
			}
			s, sok := starts.Lookup(name, p.Partition)
			e, eok := ends.Lookup(name, p.Partition)
			if sok && eok && s.Err == nil && e.Err == nil {
				tp.Messages += e.Offset - s.Offset
			}
		}
		r.Topics = append(r.Topics, tp)
	}
	return r, c.guard.err()
}

// LagInput selects groups and the window.
type LagInput struct {
	Source string `json:"source,omitempty" jsonschema:"cluster name; may be left out when only one is configured"`
	Group  string `json:"group,omitempty" jsonschema:"consumer group; every group when left out"`
	// WindowSeconds is the time between the two measurements; 0 measures once.
	WindowSeconds *float64 `json:"window_seconds,omitempty" jsonschema:"seconds between the two measurements, default 5, 0 to measure once; at most half the call timeout"`
}

// GroupLag is one consumer group.
type GroupLag struct {
	Group   string `json:"group"`
	State   string `json:"state"`
	Members int    `json:"members"`
	// Lag is the messages not yet consumed, at the second measurement.
	Lag int64 `json:"lag"`
	// LagChange is how the lag moved over the window: growing means the group
	// falls behind.
	LagChange int64 `json:"lag_change"`
	// ConsumedPerSecond is how fast the committed offsets moved.
	ConsumedPerSecond float64 `json:"consumed_per_second"`
	// ProducedPerSecond is how fast the end offsets of the group's partitions moved.
	ProducedPerSecond float64  `json:"produced_per_second"`
	Topics            []string `json:"topics"`
	Error             string   `json:"error,omitempty"`
}

// PartitionLag is one partition of the group asked for.
type PartitionLag struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	// Committed is the group's committed offset, -1 when it has none.
	Committed int64 `json:"committed"`
	End       int64 `json:"end"`
	Lag       int64 `json:"lag"`
	LagChange int64 `json:"lag_change"`
	// Member is the client id and host of the member that has the partition,
	// empty when the group has no members.
	Member string `json:"member,omitempty"`
}

// LagResult is the answer of kafka_lag.
type LagResult struct {
	Source        string         `json:"source"`
	WindowSeconds float64        `json:"window_seconds"`
	Groups        []GroupLag     `json:"groups"`
	Partitions    []PartitionLag `json:"partitions,omitempty"`
	More          int            `json:"more,omitempty"`
}

// Rows is the number of groups and partitions.
func (r LagResult) Rows() int { return len(r.Groups) + len(r.Partitions) }

// Masked is zero: groups and topics are names, not data.
func (LagResult) Masked() int { return 0 }

func (t *tools) lag(ctx context.Context, in LagInput) (LagResult, error) {
	c, err := t.cluster(in.Source)
	if err != nil {
		return LagResult{}, err
	}
	window := 5.0
	if in.WindowSeconds != nil {
		window = *in.WindowSeconds
	}
	most := time.Duration(t.s.Limits().Timeout).Seconds() / 2
	window = math.Max(0, math.Min(window, most))

	groups := []string{in.Group}
	if in.Group == "" {
		listed, err := c.adm.ListGroups(ctx)
		if err != nil {
			return LagResult{}, err
		}
		groups = listed.Groups()
		sort.Strings(groups)
	}
	r := LagResult{Source: c.Name, WindowSeconds: window, Groups: []GroupLag{}}
	if len(groups) == 0 {
		return r, c.guard.err()
	}
	before, err := c.adm.Lag(ctx, groups...)
	if err != nil {
		return r, err
	}
	after := before
	if window > 0 {
		select {
		case <-time.After(time.Duration(window * float64(time.Second))):
		case <-ctx.Done():
			return r, ctx.Err()
		}
		if after, err = c.adm.Lag(ctx, groups...); err != nil {
			return r, err
		}
	}

	for _, name := range groups {
		a, ok := after[name]
		if !ok {
			continue
		}
		g := GroupLag{Group: name, State: a.State, Members: len(a.Members), Topics: []string{}}
		if in.Group != "" && a.State == "Dead" {
			return r, fmt.Errorf("no consumer group %q", in.Group)
		}
		if err := errors.Join(a.DescribeErr, a.FetchErr); err != nil {
			g.Error = err.Error()
		}
		b := before[name]
		var consumed, produced int64
		for _, topic := range sortedKeys(a.Lag) {
			g.Topics = append(g.Topics, topic)
			for _, p := range sortedPartitions(a.Lag[topic]) {
				pa := a.Lag[topic][p]
				pb, had := b.Lag[topic][p]
				lag := max(pa.Lag, 0)
				g.Lag += lag
				pl := PartitionLag{Topic: topic, Partition: p, Committed: pa.Commit.At, End: pa.End.Offset, Lag: lag}
				if had && window > 0 {
					pl.LagChange = lag - max(pb.Lag, 0)
					if pa.Commit.At >= 0 && pb.Commit.At >= 0 {
						consumed += pa.Commit.At - pb.Commit.At
					}
					produced += pa.End.Offset - pb.End.Offset
				}
				g.LagChange += pl.LagChange
				if pa.Member != nil {
					pl.Member = pa.Member.ClientID + "@" + strings.TrimPrefix(pa.Member.ClientHost, "/")
				}
				if in.Group != "" {
					r.Partitions = append(r.Partitions, pl)
				}
			}
		}
		if window > 0 {
			g.ConsumedPerSecond = math.Round(float64(consumed)/window*10) / 10
			g.ProducedPerSecond = math.Round(float64(produced)/window*10) / 10
		}
		r.Groups = append(r.Groups, g)
	}
	sort.SliceStable(r.Groups, func(i, j int) bool { return r.Groups[i].Lag > r.Groups[j].Lag })
	sort.SliceStable(r.Partitions, func(i, j int) bool { return r.Partitions[i].Lag > r.Partitions[j].Lag })
	var cutGroups, cutParts int
	r.Groups, cutGroups = server.Cut(r.Groups, t.s.Limits().Rows)
	r.Partitions, cutParts = server.Cut(r.Partitions, t.s.Limits().Rows)
	r.More = cutGroups + cutParts
	return r, c.guard.err()
}

func sortedPartitions(m map[int32]kadm.GroupMemberLag) []int32 {
	ps := make([]int32, 0, len(m))
	for p := range m {
		ps = append(ps, p)
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
	return ps
}

// Message is one record.
type Message struct {
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	Time      string `json:"time"`
	Key       string `json:"key,omitempty"`
	// Headers hold what the producer attached, such as traceparent or the error
	// that sent the message to the dead letter topic.
	Headers map[string]string `json:"headers,omitempty"`
	// Body is the value: JSON as JSON, anything else as text; null for a
	// tombstone.
	Body any `json:"body"`
	// Size is the value's size in bytes before masking and cutting.
	Size int `json:"size"`
}

// PeekInput names the topic.
type PeekInput struct {
	Source    string `json:"source,omitempty" jsonschema:"cluster name; may be left out when only one is configured"`
	Topic     string `json:"topic" jsonschema:"a topic the configuration lists under peek, such as a dead letter topic"`
	Limit     int    `json:"limit,omitempty" jsonschema:"how many of the newest messages to return; capped by the server limit"`
	Partition *int32 `json:"partition,omitempty" jsonschema:"read only this partition"`
}

// PeekResult is the answer of kafka_peek.
type PeekResult struct {
	Source   string    `json:"source"`
	Topic    string    `json:"topic"`
	Messages []Message `json:"messages"`
	masked   int
}

// Rows is the number of messages.
func (r PeekResult) Rows() int { return len(r.Messages) }

// Masked is what was masked by key in bodies and headers.
func (r PeekResult) Masked() int { return r.masked }

func (t *tools) peekMessages(ctx context.Context, in PeekInput) (PeekResult, error) {
	c, err := t.cluster(in.Source)
	if err != nil {
		return PeekResult{}, err
	}
	if !c.peekable(in.Topic) {
		if len(c.peek) == 0 {
			return PeekResult{}, fmt.Errorf("kafka_peek is off for cluster %s", c.Name)
		}
		return PeekResult{}, fmt.Errorf("topic %q is not one kafka_peek may read: the configuration allows %s", in.Topic, strings.Join(c.peek, ", "))
	}
	limit := t.rows(in.Limit)
	starts, err := c.adm.ListStartOffsets(ctx, in.Topic)
	if err != nil {
		return PeekResult{}, err
	}
	ends, err := c.adm.ListEndOffsets(ctx, in.Topic)
	if err != nil {
		return PeekResult{}, err
	}
	if err := ends.Error(); err != nil {
		return PeekResult{}, err
	}
	if len(ends[in.Topic]) == 0 {
		return PeekResult{}, fmt.Errorf("no topic %q", in.Topic)
	}

	// Each partition is read from limit messages before its end, so the newest
	// limit messages of the topic are among what is read.
	from := map[int32]kgo.Offset{}
	end := map[int32]int64{}
	for p, e := range ends[in.Topic] {
		if in.Partition != nil && p != *in.Partition {
			continue
		}
		s, ok := starts.Lookup(in.Topic, p)
		if !ok || s.Err != nil || e.Err != nil || e.Offset <= s.Offset {
			continue
		}
		from[p] = kgo.NewOffset().At(max(s.Offset, e.Offset-int64(limit)))
		end[p] = e.Offset
	}
	r := PeekResult{Source: c.Name, Topic: in.Topic, Messages: []Message{}}
	if len(from) == 0 {
		return r, c.guard.err()
	}
	records, err := c.fetch(ctx, in.Topic, from, end)
	if err != nil {
		return r, err
	}
	sort.Slice(records, func(i, j int) bool {
		if !records[i].Timestamp.Equal(records[j].Timestamp) {
			return records[i].Timestamp.After(records[j].Timestamp)
		}
		if records[i].Partition != records[j].Partition {
			return records[i].Partition < records[j].Partition
		}
		return records[i].Offset > records[j].Offset
	})
	records, _ = server.Cut(records, limit)
	m := t.s.Masker()
	most := 4 * t.s.Limits().Text
	for _, rec := range records {
		msg := Message{
			Partition: rec.Partition, Offset: rec.Offset, Size: len(rec.Value),
			Time: rec.Timestamp.UTC().Format(time.RFC3339Nano),
			Key:  string(rec.Key),
		}
		if rec.Value != nil {
			// A body far over the text limit is cut before decoding; what is
			// left is no longer JSON and is masked as text.
			v := rec.Value
			if len(v) > most {
				v = v[:most]
			}
			var n int
			msg.Body, n = m.Body(v)
			r.masked += n
		}
		if len(rec.Headers) > 0 {
			msg.Headers = map[string]string{}
			for _, h := range rec.Headers {
				if rule, ok := m.Key(h.Key); ok {
					msg.Headers[h.Key] = "[masked:" + rule + "]"
					r.masked++
					continue
				}
				msg.Headers[h.Key] = string(h.Value)
			}
		}
		r.Messages = append(r.Messages, msg)
	}
	return r, c.guard.err()
}

// fetch reads the partitions in from up to their end offsets with a client of
// its own that has no group: assigning partitions commits nothing and leaves no
// trace on the broker. It stops when every partition reached its end, or when a
// poll brings nothing for a second, which happens when the last offsets are
// transaction markers or were compacted away.
func (c *Cluster) fetch(ctx context.Context, topic string, from map[int32]kgo.Offset, end map[int32]int64) ([]*kgo.Record, error) {
	opts := slices.Concat(c.opts, []kgo.Opt{
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: from}),
		kgo.FetchMaxBytes(8 << 20),
		kgo.FetchMaxPartitionBytes(1 << 20),
	})
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()

	var out []*kgo.Record
	left := len(end)
	for left > 0 {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		fs := cl.PollFetches(pctx)
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		got := 0
		var ferr error
		fs.EachError(func(_ string, _ int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) {
				ferr = err
			}
		})
		if ferr != nil {
			return nil, ferr
		}
		fs.EachRecord(func(rec *kgo.Record) {
			e, ok := end[rec.Partition]
			if !ok || rec.Offset >= e {
				return
			}
			got++
			out = append(out, rec)
			if rec.Offset == e-1 {
				delete(end, rec.Partition)
				left--
			}
		})
		if got == 0 {
			break
		}
	}
	return out, nil
}
