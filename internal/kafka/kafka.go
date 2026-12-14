// Package kafka reads a Kafka cluster: topics, consumer group lag and the last
// messages of a dead letter topic. It never joins a consumer group and never
// commits: messages are fetched by assigning partitions.
package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/ianfoxdev/incident-mcp/internal/config"
)

// reads are the only requests the client may send: connecting, metadata,
// offsets, describing and listing groups, and fetching.
var reads = map[int16]bool{
	int16(kmsg.ApiVersions):           true,
	int16(kmsg.SASLHandshake):         true,
	int16(kmsg.SASLAuthenticate):      true,
	int16(kmsg.Metadata):              true,
	int16(kmsg.DescribeCluster):       true,
	int16(kmsg.ListOffsets):           true,
	int16(kmsg.Fetch):                 true,
	int16(kmsg.FindCoordinator):       true,
	int16(kmsg.DescribeGroups):        true,
	int16(kmsg.ConsumerGroupDescribe): true,
	int16(kmsg.ListGroups):            true,
	int16(kmsg.OffsetFetch):           true,
}

// guard watches every request the clients write to a broker. The client code
// sends only reads; if a change in it, or in franz-go, ever sends anything else,
// every tool call of the cluster fails from then on instead of carrying on.
type guard struct {
	mu   sync.Mutex
	sent []string
}

var _ kgo.HookBrokerWrite = (*guard)(nil)

func (g *guard) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	if reads[key] {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	name := kmsg.NameForKey(key)
	if !slices.Contains(g.sent, name) {
		g.sent = append(g.sent, name)
	}
}

func (g *guard) err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.sent) == 0 {
		return nil
	}
	return fmt.Errorf("the Kafka client sent requests that are not reads (%s); no more results from this cluster", strings.Join(g.sent, ", "))
}

// Cluster is one configured cluster.
type Cluster struct {
	Name  string
	cl    *kgo.Client
	adm   *kadm.Client
	opts  []kgo.Opt
	peek  []string
	guard *guard

	checks []string
	notes  []string
}

// Open connects and reads the cluster's metadata. It fails when no broker
// answers.
func Open(ctx context.Context, c config.Kafka) (*Cluster, error) {
	g := &guard{}
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.Brokers...),
		kgo.ClientID("incident-mcp"),
		kgo.WithHooks(g),
		kgo.DialTimeout(5 * time.Second),
		// Client metrics (KIP-714) are pushed to the broker: not a read, and a
		// description of the host the server runs on.
		kgo.DisableClientMetrics(),
	}
	if c.TLS {
		opts = append(opts, kgo.Dialer((&tls.Dialer{NetDialer: &net.Dialer{Timeout: 5 * time.Second}, Config: &tls.Config{MinVersion: tls.VersionTLS12}}).DialContext))
	}
	if c.SASL != nil {
		switch c.SASL.Mechanism {
		case "PLAIN":
			opts = append(opts, kgo.SASL(plain.Auth{User: c.SASL.Username, Pass: c.SASL.Password}.AsMechanism()))
		case "SCRAM-SHA-256":
			opts = append(opts, kgo.SASL(scram.Auth{User: c.SASL.Username, Pass: c.SASL.Password}.AsSha256Mechanism()))
		case "SCRAM-SHA-512":
			opts = append(opts, kgo.SASL(scram.Auth{User: c.SASL.Username, Pass: c.SASL.Password}.AsSha512Mechanism()))
		}
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka %s: %w", c.Name, err)
	}
	k := &Cluster{Name: c.Name, cl: cl, adm: kadm.NewClient(cl), opts: opts, peek: c.Peek, guard: g}
	if err := k.check(ctx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("kafka %s: %w", c.Name, err)
	}
	return k, nil
}

// Close closes the client.
func (k *Cluster) Close() { k.cl.Close() }

// Checks are what was verified at start.
func (k *Cluster) Checks() []string { return k.checks }

// Notes are what the server could not make sure of.
func (k *Cluster) Notes() []string { return k.notes }

// writeOps are the topic operations that change a topic or its data.
var writeOps = []kadm.ACLOperation{kadm.OpWrite, kadm.OpDelete, kadm.OpAlter, kadm.OpAlterConfigs}

func (k *Cluster) check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	md, err := k.adm.Metadata(kadm.WithAuthorizedOps(ctx))
	if err != nil {
		return err
	}
	if len(md.Brokers) == 0 {
		return errors.New("no brokers in the metadata")
	}
	k.checks = []string{
		fmt.Sprintf("connected to cluster %s, %d brokers", md.Cluster, len(md.Brokers)),
		"messages are read by assigning partitions: no consumer group is joined and no offset is committed",
		"the client may send only metadata, offset, group describe and fetch requests; any other request fails every later call",
	}
	if len(k.peek) > 0 {
		k.checks = append(k.checks, "kafka_peek reads only topics matching "+strings.Join(k.peek, ", "))
	} else {
		k.notes = append(k.notes, "kafka_peek is off: no topics are listed under peek")
	}

	// The broker says which operations the principal has on each topic. The
	// client never uses them, but these are the credentials an agent holds.
	var writable []string
	for _, t := range md.Topics.Sorted() {
		if t.IsInternal || t.Err != nil {
			continue
		}
		for _, op := range t.AuthorizedOperations {
			if slices.Contains(writeOps, op) {
				writable = append(writable, t.Topic)
				break
			}
		}
	}
	if len(writable) > 0 {
		k.notes = append(k.notes, fmt.Sprintf(
			"the broker allows this principal to write, delete or alter %d topics (%s): the server sends no such request, but give it read-only ACLs, see docs/kafka.md",
			len(writable), first(writable, 3)))
	}
	return k.guard.err()
}

func first(s []string, n int) string {
	if len(s) <= n {
		return strings.Join(s, ", ")
	}
	return strings.Join(s[:n], ", ") + fmt.Sprintf(" and %d more", len(s)-n)
}

// peekable reports whether kafka_peek may read topic.
func (k *Cluster) peekable(topic string) bool {
	for _, p := range k.peek {
		if ok, _ := path.Match(p, topic); ok {
			return true
		}
	}
	return false
}

// sortedKeys returns the keys of m in order.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
