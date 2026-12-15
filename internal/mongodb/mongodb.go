// Package mongodb reads a MongoDB deployment: running operations, which
// collections are busy, replication. Its user is checked at start and must not
// be able to write anywhere, and its client may send only read commands.
package mongodb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ianfoxdev/incident-mcp/internal/config"
)

// reads are the commands the client may send. Handshakes are not monitored by
// the driver and need no entry.
var reads = map[string]bool{
	"hello": true, "isMaster": true, "ismaster": true, "ping": true, "buildInfo": true,
	"connectionStatus": true, "endSessions": true,
	"find": true, "getMore": true, "killCursors": true, "aggregate": true, "count": true,
	"currentOp": true, "top": true, "serverStatus": true, "replSetGetStatus": true,
	"listDatabases": true, "listCollections": true, "listIndexes": true,
	"collStats": true, "dbStats": true, "explain": true,
}

// writeStages make an aggregation write.
var writeStages = []string{"$out", "$merge"}

// guard watches every command the client sends. The code sends only reads; if
// a change in it or in the driver ever sends anything else, every later tool
// call of the deployment fails instead of carrying on.
type guard struct {
	mu   sync.Mutex
	sent []string
}

func (g *guard) started(_ context.Context, e *event.CommandStartedEvent) {
	if why := notRead(e.CommandName, e.Command); why != "" {
		g.mu.Lock()
		defer g.mu.Unlock()
		if !slices.Contains(g.sent, why) {
			g.sent = append(g.sent, why)
		}
	}
}

// notRead says why a command is not a read, or "" when it is.
func notRead(name string, cmd bson.Raw) string {
	if !reads[name] {
		return name
	}
	switch name {
	case "aggregate":
		if stage := writeStage(cmd); stage != "" {
			return "aggregate with " + stage
		}
	case "explain":
		inner, ok := cmd.Lookup("explain").DocumentOK()
		if !ok {
			return "explain"
		}
		el, err := inner.IndexErr(0)
		if err != nil {
			return "explain"
		}
		if k := el.Key(); !slices.Contains([]string{"find", "aggregate", "count"}, k) {
			return "explain of " + k
		}
		if stage := writeStage(inner); stage != "" {
			return "explain of aggregate with " + stage
		}
	}
	return ""
}

// writeStage returns the first stage of an aggregate command that writes.
func writeStage(cmd bson.Raw) string {
	stages, ok := cmd.Lookup("pipeline").ArrayOK()
	if !ok {
		return ""
	}
	vals, _ := stages.Values()
	for _, v := range vals {
		doc, ok := v.DocumentOK()
		if !ok {
			continue
		}
		if el, err := doc.IndexErr(0); err == nil && slices.Contains(writeStages, el.Key()) {
			return el.Key()
		}
	}
	return ""
}

func (g *guard) err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.sent) == 0 {
		return nil
	}
	return fmt.Errorf("the MongoDB client sent commands that are not reads (%s); no more results from this deployment", strings.Join(g.sent, ", "))
}

// Deployment is one configured deployment.
type Deployment struct {
	Name   string
	client *mongo.Client
	guard  *guard
	// can holds the monitoring actions the user has on the cluster.
	can map[string]bool

	checks []string
	notes  []string
}

// Open connects and checks the user. It fails when the server does not answer
// or the user can write.
func Open(ctx context.Context, c config.MongoDB) (*Deployment, error) {
	g := &guard{}
	opts := options.Client().ApplyURI(c.URI).
		SetAppName("incident-mcp").
		SetMaxPoolSize(2).
		SetServerSelectionTimeout(5 * time.Second).
		// With a client timeout the driver sends each call's deadline as
		// maxTimeMS, so the server stops the work when the tool call times out.
		SetTimeout(time.Minute).
		SetMonitor(&event.CommandMonitor{Started: g.started})
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, fmt.Errorf("mongodb %s: %w", c.Name, err)
	}
	d := &Deployment{Name: c.Name, client: client, guard: g, can: map[string]bool{}}
	if err := d.check(ctx); err != nil {
		_ = client.Disconnect(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("mongodb %s: %w", c.Name, err)
	}
	return d, nil
}

// Close disconnects.
func (d *Deployment) Close() { _ = d.client.Disconnect(context.Background()) }

// Checks are what was verified at start.
func (d *Deployment) Checks() []string { return d.checks }

// Notes are what the server could not make sure of, or tools that are off.
func (d *Deployment) Notes() []string { return d.notes }

// admin runs a command on the admin database and decodes the answer.
func (d *Deployment) admin(ctx context.Context, cmd bson.D, out any) error {
	if err := d.guard.err(); err != nil {
		return err
	}
	return d.client.Database("admin").RunCommand(ctx, cmd).Decode(out)
}

// monitoring are the cluster actions the tools use, and what each is for.
var monitoring = []struct{ action, use string }{
	{"inprog", "running operations (currentOp)"},
	{"top", "time spent per collection (top)"},
	{"replSetGetStatus", "replication state"},
	{"serverStatus", "server status"},
}

func (d *Deployment) check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var build struct {
		Version string `bson:"version"`
	}
	if err := d.admin(ctx, bson.D{{Key: "buildInfo", Value: 1}}, &build); err != nil {
		return err
	}
	var hello struct {
		SetName string `bson:"setName"`
		Msg     string `bson:"msg"`
	}
	if err := d.admin(ctx, bson.D{{Key: "hello", Value: 1}}, &hello); err != nil {
		return err
	}
	topology := "a single server"
	switch {
	case hello.Msg == "isdbgrid":
		topology = "a sharded cluster through mongos"
	case hello.SetName != "":
		topology = "replica set " + hello.SetName
	}
	d.checks = append(d.checks, fmt.Sprintf("connected to MongoDB %s, %s", build.Version, topology))
	if major, _ := strconv.Atoi(strings.SplitN(build.Version, ".", 2)[0]); major < 6 {
		d.notes = append(d.notes, "MongoDB "+build.Version+" is older than 6.0, the oldest version tested")
	}

	var status struct {
		AuthInfo auth `bson:"authInfo"`
	}
	if err := d.admin(ctx, bson.D{{Key: "connectionStatus", Value: 1}, {Key: "showPrivileges", Value: true}}, &status); err != nil {
		return err
	}
	if problem := status.AuthInfo.writeProblem(); problem != "" {
		return errors.New(problem + "; connect as a user with only read and monitoring roles, see docs/mongodb.md")
	}
	d.checks = append(d.checks, "the user has no privilege that writes, kills operations or changes the server",
		"the client may send only read commands; any other command, or an aggregation with $out or $merge, fails every later call")
	d.can = status.AuthInfo.clusterActions()
	for _, m := range monitoring {
		if !d.can[m.action] {
			d.notes = append(d.notes, fmt.Sprintf("the user lacks %s on the cluster: no %s; the clusterMonitor role has it", m.action, m.use))
		}
	}
	return d.guard.err()
}

// auth is the part of connectionStatus that says who is connected and what
// they may do.
type auth struct {
	Users      []bson.Raw  `bson:"authenticatedUsers"`
	Privileges []privilege `bson:"authenticatedUserPrivileges"`
}

type privilege struct {
	Resource struct {
		DB          *string `bson:"db"`
		Collection  *string `bson:"collection"`
		Cluster     bool    `bson:"cluster"`
		AnyResource bool    `bson:"anyResource"`
		// SystemBuckets is the buckets collection of time series collections.
		SystemBuckets *string `bson:"system_buckets"`
	} `bson:"resource"`
	Actions []string `bson:"actions"`
}

// writeActions change data, the shape of a database, users, or the running
// server, or stop other people's work.
var writeActions = map[string]bool{
	// data
	"insert": true, "update": true, "remove": true, "bypassDocumentValidation": true,
	"applyOps": true, "applicationMessage": true,
	// schema
	"createCollection": true, "dropCollection": true, "dropDatabase": true,
	"renameCollection": true, "renameCollectionSameDB": true, "convertToCapped": true,
	"collMod": true, "createIndex": true, "dropIndex": true, "compact": true,
	"reIndex": true, "cleanupOrphaned": true, "validate": true,
	// users and roles
	"createUser": true, "dropUser": true, "updateUser": true, "changePassword": true,
	"changeOwnPassword": true, "grantRole": true, "revokeRole": true, "createRole": true,
	"dropRole": true, "updateRole": true,
	// the server and other sessions
	"killop": true, "killAnySession": true, "killAnyCursor": true, "fsync": true,
	"shutdown": true, "setParameter": true, "replSetConfigure": true,
	"replSetStateChange": true, "resync": true, "logRotate": true, "setFeatureCompatibilityVersion": true,
	"enableProfiler": true, "flushRouterConfig": true, "moveChunk": true, "splitChunk": true,
	"enableSharding": true, "addShard": true, "removeShard": true, "unlock": true,
	"internal": true,
}

// writeProblem says why the user is not read-only, or "" when it is. No
// authenticated user means the server may not check access at all, and then
// anyone can write.
func (a auth) writeProblem() string {
	if len(a.Users) == 0 {
		return "connected without a user, so nothing proves the connection is read-only"
	}
	found := map[string][]string{}
	for _, p := range a.Privileges {
		for _, act := range p.Actions {
			if writeActions[act] {
				where := p.resource()
				if !slices.Contains(found[act], where) {
					found[act] = append(found[act], where)
				}
			}
		}
	}
	if len(found) == 0 {
		return ""
	}
	names := make([]string, 0, len(found))
	for act := range found {
		names = append(names, act)
	}
	// The ones that change data come first: they are what the reader looks for.
	first := []string{"insert", "update", "remove", "dropCollection", "dropDatabase", "killop"}
	sort.Slice(names, func(i, j int) bool {
		pi, pj := slices.Index(first, names[i]), slices.Index(first, names[j])
		if pi < 0 {
			pi = len(first)
		}
		if pj < 0 {
			pj = len(first)
		}
		if pi != pj {
			return pi < pj
		}
		return names[i] < names[j]
	})
	acts := make([]string, 0, len(found))
	for _, act := range names {
		where := found[act]
		sort.Strings(where)
		on := where[0]
		if len(where) > 1 {
			on += fmt.Sprintf(" and %d more", len(where)-1)
		}
		acts = append(acts, act+" on "+on)
	}
	if len(acts) > 5 {
		acts = append(acts[:5], fmt.Sprintf("%d more", len(acts)-5))
	}
	return "the user can write: " + strings.Join(acts, ", ")
}

func (p privilege) resource() string {
	r := p.Resource
	switch {
	case r.AnyResource:
		return "any resource"
	case r.Cluster:
		return "the cluster"
	case r.SystemBuckets != nil:
		return "time series buckets"
	case r.DB == nil:
		return "an unknown resource"
	}
	db, coll := *r.DB, ""
	if r.Collection != nil {
		coll = *r.Collection
	}
	switch {
	case db == "" && coll == "":
		return "every database"
	case db == "":
		return "collection " + coll + " in every database"
	case coll == "":
		return "database " + db
	}
	return db + "." + coll
}

// clusterActions are the actions the user has on the cluster resource.
func (a auth) clusterActions() map[string]bool {
	can := map[string]bool{}
	for _, p := range a.Privileges {
		if p.Resource.Cluster || p.Resource.AnyResource {
			for _, act := range p.Actions {
				can[act] = true
			}
		}
	}
	return can
}
