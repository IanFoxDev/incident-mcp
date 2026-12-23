package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// Register adds the MongoDB tools for deployments. With none it adds none.
func Register(s *server.Server, deployments []*Deployment) {
	if len(deployments) == 0 {
		return
	}
	t := &tools{s: s, ds: deployments}
	src := " Deployments: " + t.names() + "."
	server.Add(s, &mcp.Tool{
		Name: "mongo_ops",
		Description: "Operations running now and transactions left open, longest first: type, namespace, how long they " +
			"have run, whether they wait for a lock, the plan (COLLSCAN reads the whole collection), the client, and the " +
			"command with its values replaced by ?. An idle session with a transaction holds its locks until it ends." + src,
	}, t.ops)
	server.Add(s, &mcp.Tool{
		Name: "mongo_top",
		Description: "Which collections the server spends time on, measured twice window_seconds apart: time and " +
			"operations per collection in the window, reads and writes apart. Not available through mongos." + src,
	}, t.top)
	server.Add(s, &mcp.Tool{
		Name: "mongo_replication",
		Description: "Replica set members: state, health, how far each is behind the primary, its sync source and last " +
			"heartbeat message, and how many hours the oplog holds." + src,
	}, t.replication)
	server.Add(s, &mcp.Tool{
		Name: "mongo_indexes",
		Description: "The indexes of one collection with their keys, options, size and how often each was used since " +
			"the server started, and the collection's document count and size. An index nobody uses still costs every " +
			"write." + src,
	}, t.indexes)
	for _, d := range deployments {
		s.AddPart(server.Part{Source: d.Name, Kind: "mongodb", Read: func(ctx context.Context, _ server.Window) (any, error) {
			return t.snapshot(ctx, d)
		}})
	}
}

type tools struct {
	s  *server.Server
	ds []*Deployment
}

func (t *tools) names() string {
	var n []string
	for _, d := range t.ds {
		n = append(n, d.Name)
	}
	return strings.Join(n, ", ")
}

func (t *tools) deployment(name string) (*Deployment, error) {
	if name == "" {
		if len(t.ds) == 1 {
			return t.ds[0], nil
		}
		return nil, fmt.Errorf("more than one deployment is configured: pass source, one of %s", t.names())
	}
	for _, d := range t.ds {
		if d.Name == name {
			return d, nil
		}
	}
	return nil, fmt.Errorf("no deployment %q: pass one of %s", name, t.names())
}

func (t *tools) rows(asked int) int {
	if asked <= 0 || asked > t.s.Limits().Rows {
		return t.s.Limits().Rows
	}
	return asked
}

// need fails when the user lacks a cluster action the tool uses.
func (d *Deployment) need(action string) error {
	if !d.can[action] {
		return fmt.Errorf("the user of %s lacks %s on the cluster; give it the clusterMonitor role", d.Name, action)
	}
	return nil
}

// aggregate runs a pipeline we wrote on database db and decodes every document.
func (d *Deployment) aggregate(ctx context.Context, db string, pipeline bson.A, out any) error {
	if err := d.guard.err(); err != nil {
		return err
	}
	cur, err := d.client.Database(db).Aggregate(ctx, pipeline)
	if err != nil {
		return err
	}
	if err := cur.All(ctx, out); err != nil {
		return err
	}
	return d.guard.err()
}

// SourceInput names the deployment.
type SourceInput struct {
	Source string `json:"source,omitempty" jsonschema:"deployment name; may be left out when only one is configured"`
}

// OpsInput filters operations.
type OpsInput struct {
	Source     string  `json:"source,omitempty" jsonschema:"deployment name; may be left out when only one is configured"`
	MinSeconds float64 `json:"min_seconds,omitempty" jsonschema:"hide operations and transactions younger than this"`
	Limit      int     `json:"limit,omitempty" jsonschema:"most operations to return; capped by the server limit"`
}

// Op is a running operation or an idle session that holds a transaction.
type Op struct {
	OpID string `json:"opid,omitempty"`
	// Type is op for running work and idleSession for a transaction left open.
	Type string `json:"type"`
	Op   string `json:"op,omitempty"`
	NS   string `json:"ns,omitempty"`
	// Seconds is how long the operation has run, or the transaction has been open.
	Seconds            float64 `json:"seconds"`
	TransactionSeconds float64 `json:"transaction_seconds,omitempty"`
	WaitingForLock     bool    `json:"waiting_for_lock,omitempty"`
	PlanSummary        string  `json:"plan_summary,omitempty"`
	App                string  `json:"app,omitempty"`
	Client             string  `json:"client,omitempty"`
	ConnectionID       string  `json:"connection_id,omitempty"`
	// Command is the command as JSON with every value replaced by ?.
	Command string `json:"command,omitempty"`
}

// OpsResult is the answer of mongo_ops.
type OpsResult struct {
	Source string `json:"source"`
	Ops    []Op   `json:"ops"`
	More   int    `json:"more,omitempty"`
}

// Rows is the number of operations.
func (r OpsResult) Rows() int { return len(r.Ops) }

// Masked is zero: commands lose their values, the server masks the rest.
func (OpsResult) Masked() int { return 0 }

// IDKeys keeps operation and connection ids out of masking.
func (OpsResult) IDKeys() []string { return []string{"opid", "connection_id"} }

// currentOp is the part of a $currentOp document the tool reads.
type currentOp struct {
	OpID         bson.RawValue `bson:"opid"`
	Type         string        `bson:"type"`
	Op           string        `bson:"op"`
	NS           string        `bson:"ns"`
	Desc         string        `bson:"desc"`
	Micros       int64         `bson:"microsecs_running"`
	Waiting      bool          `bson:"waitingForLock"`
	PlanSummary  string        `bson:"planSummary"`
	AppName      string        `bson:"appName"`
	Client       string        `bson:"client"`
	ClientS      string        `bson:"client_s"`
	ConnectionID bson.RawValue `bson:"connectionId"`
	Command      bson.Raw      `bson:"command"`
	Transaction  *struct {
		OpenMicros int64 `bson:"timeOpenMicros"`
	} `bson:"transaction"`
}

func (o currentOp) op() Op {
	r := Op{
		OpID: idString(o.OpID), Type: o.Type, Op: o.Op, NS: o.NS, WaitingForLock: o.Waiting,
		PlanSummary: o.PlanSummary, App: o.AppName, Client: o.Client, ConnectionID: idString(o.ConnectionID),
		Seconds: round(float64(o.Micros) / 1e6),
	}
	if r.Client == "" {
		r.Client = o.ClientS
	}
	if o.Transaction != nil {
		r.TransactionSeconds = round(float64(o.Transaction.OpenMicros) / 1e6)
		if o.Type == "idleSession" {
			r.Seconds = r.TransactionSeconds
		}
	}
	if len(o.Command) > 0 {
		r.Command = Shape(o.Command)
	}
	return r
}

func idString(v bson.RawValue) string {
	switch v.Type {
	case bson.TypeInt32:
		return fmt.Sprint(v.Int32())
	case bson.TypeInt64:
		return fmt.Sprint(v.Int64())
	case bson.TypeString:
		return v.StringValue()
	}
	return ""
}

func round(f float64) float64 { return math.Round(f*10) / 10 }

// The fields of a command that say nothing about the query and may carry ids
// of the session or the cluster.
var commandNoise = map[string]bool{
	"lsid": true, "$clusterTime": true, "$db": true, "$readPreference": true, "txnNumber": true,
	"autocommit": true, "startTransaction": true, "$audit": true, "$client": true, "mayBypassWriteBlocking": true,
}

// Shape returns a command as JSON with the values replaced by ?, keeping the
// command name and its collection, field names and operators. A filter shows
// which fields are searched and how, and none of the values searched for.
func Shape(cmd bson.Raw) string {
	elems, err := cmd.Elements()
	if err != nil {
		return ""
	}
	var out bson.D
	for i, e := range elems {
		k := e.Key()
		if commandNoise[k] {
			continue
		}
		if i == 0 && e.Value().Type == bson.TypeString {
			out = append(out, bson.E{Key: k, Value: e.Value().StringValue()})
			continue
		}
		out = append(out, bson.E{Key: k, Value: shape(e.Value())})
	}
	b, err := json.Marshal(dToMap(out))
	if err != nil {
		return ""
	}
	return string(b)
}

func shape(v bson.RawValue) any {
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		elems, _ := v.Document().Elements()
		var d bson.D
		for _, e := range elems {
			d = append(d, bson.E{Key: e.Key(), Value: shape(e.Value())})
		}
		return d
	case bson.TypeArray:
		vals, _ := v.Array().Values()
		a := make([]any, 0, len(vals))
		for _, x := range vals {
			a = append(a, shape(x))
		}
		return a
	}
	return "?"
}

// orderedJSON keeps the order of a bson.D when it is written as JSON.
type orderedJSON bson.D

func (d orderedJSON) MarshalJSON() ([]byte, error) {
	var b strings.Builder
	b.WriteByte('{')
	for i, e := range d {
		if i > 0 {
			b.WriteByte(',')
		}
		k, _ := json.Marshal(e.Key)
		v, err := json.Marshal(dToMap(e.Value))
		if err != nil {
			return nil, err
		}
		b.Write(k)
		b.WriteByte(':')
		b.Write(v)
	}
	b.WriteByte('}')
	return []byte(b.String()), nil
}

func dToMap(v any) any {
	switch x := v.(type) {
	case bson.D:
		return orderedJSON(x)
	case []any:
		for i := range x {
			x[i] = dToMap(x[i])
		}
	}
	return v
}

func (t *tools) ops(ctx context.Context, in OpsInput) (OpsResult, error) {
	d, err := t.deployment(in.Source)
	if err != nil {
		return OpsResult{}, err
	}
	return d.ops(ctx, in.MinSeconds, t.rows(in.Limit))
}

func (d *Deployment) ops(ctx context.Context, minSeconds float64, limit int) (OpsResult, error) {
	if err := d.need("inprog"); err != nil {
		return OpsResult{}, err
	}
	micros := int64(minSeconds * 1e6)
	pipeline := bson.A{
		bson.D{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}, {Key: "idleSessions", Value: true}}}},
		bson.D{{Key: "$match", Value: bson.D{
			{Key: "appName", Value: bson.D{{Key: "$ne", Value: "incident-mcp"}}},
			// Drivers wait for topology changes with an awaitable hello that stays
			// open for seconds, and secondaries tail the oplog: neither is work.
			{Key: "command.topologyVersion", Value: bson.D{{Key: "$exists", Value: false}}},
			{Key: "ns", Value: bson.D{{Key: "$ne", Value: "local.oplog.rs"}}},
			{Key: "$or", Value: bson.A{
				// Client operations: internal threads run with op none and no namespace.
				bson.D{{Key: "type", Value: "op"}, {Key: "active", Value: true}, {Key: "op", Value: bson.D{{Key: "$ne", Value: "none"}}}, {Key: "microsecs_running", Value: bson.D{{Key: "$gte", Value: micros}}}},
				bson.D{{Key: "transaction.timeOpenMicros", Value: bson.D{{Key: "$gte", Value: micros}}}},
			}},
		}}},
		bson.D{{Key: "$addFields", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$max", Value: bson.A{"$microsecs_running", "$transaction.timeOpenMicros"}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "age", Value: -1}}}},
		// More than asked, to say how many were left out.
		bson.D{{Key: "$limit", Value: limit + 1000}},
	}
	var docs []currentOp
	if err := d.aggregate(ctx, "admin", pipeline, &docs); err != nil {
		return OpsResult{}, err
	}
	r := OpsResult{Source: d.Name, Ops: []Op{}}
	for i, o := range docs {
		if i == limit {
			r.More = len(docs) - limit
			break
		}
		r.Ops = append(r.Ops, o.op())
	}
	return r, nil
}

// TopInput sets the window.
type TopInput struct {
	Source        string   `json:"source,omitempty" jsonschema:"deployment name; may be left out when only one is configured"`
	WindowSeconds *float64 `json:"window_seconds,omitempty" jsonschema:"seconds between the two measurements, default 5, 0 for totals since the server started; at most half the call timeout"`
	Limit         int      `json:"limit,omitempty" jsonschema:"most collections to return; capped by the server limit"`
}

// Busy is the time one collection took in the window.
type Busy struct {
	NS string `json:"ns"`
	// TimeMS is the time spent on the collection, ReadMS and WriteMS its parts.
	TimeMS  float64 `json:"time_ms"`
	ReadMS  float64 `json:"read_ms"`
	WriteMS float64 `json:"write_ms"`
	// Operations by kind.
	Queries  int64 `json:"queries"`
	GetMore  int64 `json:"getmore"`
	Inserts  int64 `json:"inserts"`
	Updates  int64 `json:"updates"`
	Removes  int64 `json:"removes"`
	Commands int64 `json:"commands"`
}

// TopResult is the answer of mongo_top.
type TopResult struct {
	Source        string  `json:"source"`
	WindowSeconds float64 `json:"window_seconds"`
	Collections   []Busy  `json:"collections"`
	More          int     `json:"more,omitempty"`
}

// Rows is the number of collections.
func (r TopResult) Rows() int { return len(r.Collections) }

// Masked is zero: names only.
func (TopResult) Masked() int { return 0 }

type usage struct {
	Time  int64 `bson:"time"`
	Count int64 `bson:"count"`
}

type topEntry struct {
	Total     usage `bson:"total"`
	ReadLock  usage `bson:"readLock"`
	WriteLock usage `bson:"writeLock"`
	Queries   usage `bson:"queries"`
	GetMore   usage `bson:"getmore"`
	Insert    usage `bson:"insert"`
	Update    usage `bson:"update"`
	Remove    usage `bson:"remove"`
	Commands  usage `bson:"commands"`
}

func (d *Deployment) topOnce(ctx context.Context) (map[string]topEntry, error) {
	var raw struct {
		Totals bson.Raw `bson:"totals"`
	}
	if err := d.admin(ctx, bson.D{{Key: "top", Value: 1}}, &raw); err != nil {
		return nil, err
	}
	elems, err := raw.Totals.Elements()
	if err != nil {
		return nil, err
	}
	out := map[string]topEntry{}
	for _, e := range elems {
		doc, ok := e.Value().DocumentOK()
		if !ok {
			continue // "note"
		}
		var te topEntry
		if err := bson.Unmarshal(doc, &te); err != nil {
			return nil, err
		}
		out[e.Key()] = te
	}
	return out, nil
}

func (t *tools) top(ctx context.Context, in TopInput) (TopResult, error) {
	d, err := t.deployment(in.Source)
	if err != nil {
		return TopResult{}, err
	}
	if err := d.need("top"); err != nil {
		return TopResult{}, err
	}
	window := 5.0
	if in.WindowSeconds != nil {
		window = *in.WindowSeconds
	}
	if half := time.Duration(t.s.Limits().Timeout).Seconds() / 2; window > half || window < 0 {
		return TopResult{}, fmt.Errorf("window_seconds must be between 0 and %g, half the call timeout", half)
	}
	all, err := d.busy(ctx, time.Duration(window*float64(time.Second)))
	if err != nil {
		return TopResult{}, err
	}
	r := TopResult{Source: d.Name, WindowSeconds: window, Collections: []Busy{}}
	limit := t.rows(in.Limit)
	if len(all) > limit {
		r.More = len(all) - limit
		all = all[:limit]
	}
	r.Collections = append(r.Collections, all...)
	return r, nil
}

// busy reads top twice, window apart, and returns the collections that took
// time in between, the busiest first. With no window it returns the totals.
func (d *Deployment) busy(ctx context.Context, window time.Duration) ([]Busy, error) {
	before := map[string]topEntry{}
	if window > 0 {
		var err error
		if before, err = d.topOnce(ctx); err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(window):
		}
	}
	after, err := d.topOnce(ctx)
	if err != nil {
		return nil, err
	}
	var all []Busy
	for ns, a := range after {
		if isInternal(ns) {
			continue
		}
		b := before[ns]
		ms := func(x, y usage) float64 { return round(float64(x.Time-y.Time) / 1e3) }
		n := func(x, y usage) int64 { return x.Count - y.Count }
		busy := Busy{
			NS: ns, TimeMS: ms(a.Total, b.Total), ReadMS: ms(a.ReadLock, b.ReadLock), WriteMS: ms(a.WriteLock, b.WriteLock),
			Queries: n(a.Queries, b.Queries), GetMore: n(a.GetMore, b.GetMore), Inserts: n(a.Insert, b.Insert),
			Updates: n(a.Update, b.Update), Removes: n(a.Remove, b.Remove), Commands: n(a.Commands, b.Commands),
		}
		if busy.TimeMS > 0 || n(a.Total, b.Total) > 0 {
			all = append(all, busy)
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].TimeMS != all[j].TimeMS {
			return all[i].TimeMS > all[j].TimeMS
		}
		return all[i].NS < all[j].NS
	})
	return all, nil
}

// isInternal reports whether a namespace is the server's own.
func isInternal(ns string) bool {
	db, _, _ := strings.Cut(ns, ".")
	return db == "admin" || db == "local" || db == "config" || ns == ""
}

// Member is one replica set member.
type Member struct {
	Name       string `json:"name"`
	State      string `json:"state"`
	Healthy    bool   `json:"healthy"`
	Self       bool   `json:"self,omitempty"`
	LastOpTime string `json:"last_optime,omitempty"`
	// LagSeconds is how far the member's last applied write is behind the primary's.
	LagSeconds float64 `json:"lag_seconds"`
	SyncSource string  `json:"sync_source,omitempty"`
	PingMS     int64   `json:"ping_ms,omitempty"`
	Message    string  `json:"message,omitempty"`
}

// ReplicationResult is the answer of mongo_replication.
type ReplicationResult struct {
	Source  string   `json:"source"`
	Set     string   `json:"set"`
	Members []Member `json:"members"`
	// OplogHours is the time between the first and the last entry of the oplog
	// of the server the client is connected to: a member further behind than
	// this cannot catch up.
	OplogHours float64 `json:"oplog_hours,omitempty"`
	Note       string  `json:"note,omitempty"`
}

// Rows is the number of members.
func (r ReplicationResult) Rows() int { return len(r.Members) }

// Masked is zero: names only.
func (ReplicationResult) Masked() int { return 0 }

func (t *tools) replication(ctx context.Context, in SourceInput) (ReplicationResult, error) {
	d, err := t.deployment(in.Source)
	if err != nil {
		return ReplicationResult{}, err
	}
	return d.replication(ctx)
}

func (d *Deployment) replication(ctx context.Context) (ReplicationResult, error) {
	if err := d.need("replSetGetStatus"); err != nil {
		return ReplicationResult{}, err
	}
	var st struct {
		Set     string `bson:"set"`
		Members []struct {
			Name       string    `bson:"name"`
			Health     float64   `bson:"health"`
			State      string    `bson:"stateStr"`
			Self       bool      `bson:"self"`
			OpTime     time.Time `bson:"optimeDate"`
			SyncSource string    `bson:"syncSourceHost"`
			PingMS     int64     `bson:"pingMs"`
			Message    string    `bson:"lastHeartbeatMessage"`
			InfoMsg    string    `bson:"infoMessage"`
		} `bson:"members"`
	}
	if err := d.admin(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}, &st); err != nil {
		var ce mongo.CommandError
		if errors.As(err, &ce) && (ce.Code == 76 || ce.Code == 94) { // NoReplicationEnabled, NotYetInitialized
			return ReplicationResult{Source: d.Name, Members: []Member{}, Note: "not a replica set: " + ce.Message}, nil
		}
		return ReplicationResult{}, err
	}
	var primary time.Time
	for _, m := range st.Members {
		if m.State == "PRIMARY" {
			primary = m.OpTime
		}
	}
	r := ReplicationResult{Source: d.Name, Set: st.Set, Members: []Member{}}
	for _, m := range st.Members {
		mem := Member{Name: m.Name, State: m.State, Healthy: m.Health == 1, Self: m.Self, SyncSource: m.SyncSource, PingMS: m.PingMS, Message: m.Message}
		if mem.Message == "" {
			mem.Message = m.InfoMsg
		}
		if !m.OpTime.IsZero() {
			mem.LastOpTime = m.OpTime.UTC().Format(time.RFC3339)
			if !primary.IsZero() {
				mem.LagSeconds = math.Max(0, primary.Sub(m.OpTime).Seconds())
			}
		}
		r.Members = append(r.Members, mem)
	}
	if primary.IsZero() {
		r.Note = "no member is PRIMARY: writes are not accepted"
	}
	hours, err := d.oplogHours(ctx)
	switch {
	case err != nil:
		r.Note = strings.TrimPrefix(r.Note+"; ", "; ") + "oplog window unknown: " + err.Error()
	default:
		r.OplogHours = hours
	}
	return r, nil
}

// oplogHours is the time between the first and the last oplog entry.
func (d *Deployment) oplogHours(ctx context.Context) (float64, error) {
	if err := d.guard.err(); err != nil {
		return 0, err
	}
	oplog := d.client.Database("local").Collection("oplog.rs")
	end := func(dir int) (time.Time, error) {
		var e struct {
			Wall time.Time `bson:"wall"`
		}
		opts := options.FindOne().SetSort(bson.D{{Key: "$natural", Value: dir}}).SetProjection(bson.D{{Key: "wall", Value: 1}})
		err := oplog.FindOne(ctx, bson.D{}, opts).Decode(&e)
		return e.Wall, err
	}
	first, err := end(1)
	if err != nil {
		return 0, err
	}
	last, err := end(-1)
	if err != nil {
		return 0, err
	}
	return math.Round(last.Sub(first).Hours()*100) / 100, d.guard.err()
}

// IndexesInput names the collection.
type IndexesInput struct {
	Source     string `json:"source,omitempty" jsonschema:"deployment name; may be left out when only one is configured"`
	Database   string `json:"database" jsonschema:"database name, such as shop"`
	Collection string `json:"collection" jsonschema:"collection name, such as carts"`
}

// Index is one index with its use.
type Index struct {
	Name string `json:"name"`
	// Key is the key pattern as JSON, such as {"user":1,"created":-1}.
	Key       string `json:"key"`
	Unique    bool   `json:"unique,omitempty"`
	Sparse    bool   `json:"sparse,omitempty"`
	Partial   bool   `json:"partial,omitempty"`
	TTL       *int64 `json:"ttl_seconds,omitempty"`
	SizeBytes int64  `json:"size_bytes"`
	// Uses is how many operations used the index since UsedSince.
	Uses      int64  `json:"uses"`
	UsedSince string `json:"used_since,omitempty"`
}

// IndexesResult is the answer of mongo_indexes.
type IndexesResult struct {
	Source    string  `json:"source"`
	Namespace string  `json:"ns"`
	Documents int64   `json:"documents"`
	SizeBytes int64   `json:"size_bytes"`
	Indexes   []Index `json:"indexes"`
	Note      string  `json:"note,omitempty"`
}

// Rows is the number of indexes.
func (r IndexesResult) Rows() int { return len(r.Indexes) }

// Masked is zero: names only.
func (IndexesResult) Masked() int { return 0 }

func (t *tools) indexes(ctx context.Context, in IndexesInput) (IndexesResult, error) {
	d, err := t.deployment(in.Source)
	if err != nil {
		return IndexesResult{}, err
	}
	if in.Database == "" || in.Collection == "" {
		return IndexesResult{}, errors.New("pass database and collection")
	}
	if err := d.guard.err(); err != nil {
		return IndexesResult{}, err
	}
	coll := d.client.Database(in.Database).Collection(in.Collection)
	var specs []struct {
		Name    string   `bson:"name"`
		Key     bson.Raw `bson:"key"`
		Unique  bool     `bson:"unique"`
		Sparse  bool     `bson:"sparse"`
		Partial bson.Raw `bson:"partialFilterExpression"`
		TTL     *int64   `bson:"expireAfterSeconds"`
	}
	cur, err := coll.Indexes().List(ctx)
	if err != nil {
		return IndexesResult{}, err
	}
	if err := cur.All(ctx, &specs); err != nil {
		return IndexesResult{}, err
	}
	r := IndexesResult{Source: d.Name, Namespace: in.Database + "." + in.Collection, Indexes: []Index{}}
	if len(specs) == 0 {
		return r, fmt.Errorf("no collection %s, or it has no indexes", r.Namespace)
	}

	var stats []struct {
		Storage struct {
			Count      int64            `bson:"count"`
			Size       int64            `bson:"size"`
			IndexSizes map[string]int64 `bson:"indexSizes"`
		} `bson:"storageStats"`
	}
	statsCur, err := coll.Aggregate(ctx, bson.A{bson.D{{Key: "$collStats", Value: bson.D{{Key: "storageStats", Value: bson.D{}}}}}})
	if err == nil {
		err = statsCur.All(ctx, &stats)
	}
	if err != nil {
		r.Note = "sizes unknown: " + err.Error()
	}
	sizes := map[string]int64{}
	if len(stats) > 0 {
		r.Documents, r.SizeBytes, sizes = stats[0].Storage.Count, stats[0].Storage.Size, stats[0].Storage.IndexSizes
	}

	var uses []struct {
		Name     string `bson:"name"`
		Accesses struct {
			Ops   int64     `bson:"ops"`
			Since time.Time `bson:"since"`
		} `bson:"accesses"`
	}
	usesCur, err := coll.Aggregate(ctx, bson.A{bson.D{{Key: "$indexStats", Value: bson.D{}}}})
	if err == nil {
		err = usesCur.All(ctx, &uses)
	}
	if err != nil {
		r.Note = strings.TrimPrefix(r.Note+"; ", "; ") + "use unknown: " + err.Error()
	}
	used := map[string]int{}
	for i, u := range uses {
		used[u.Name] = i + 1
	}
	for _, s := range specs {
		idx := Index{Name: s.Name, Key: KeyPattern(s.Key), Unique: s.Unique, Sparse: s.Sparse, Partial: len(s.Partial) > 0, TTL: s.TTL, SizeBytes: sizes[s.Name]}
		if i := used[s.Name]; i > 0 {
			idx.Uses = uses[i-1].Accesses.Ops
			idx.UsedSince = uses[i-1].Accesses.Since.UTC().Format(time.RFC3339)
		}
		r.Indexes = append(r.Indexes, idx)
	}
	return r, d.guard.err()
}

// KeyPattern writes an index key pattern as JSON, values kept: they are 1, -1 or an index
// type such as "text".
func KeyPattern(key bson.Raw) string {
	elems, err := key.Elements()
	if err != nil {
		return ""
	}
	var d bson.D
	for _, e := range elems {
		var v any
		switch e.Value().Type {
		case bson.TypeString:
			v = e.Value().StringValue()
		default:
			f, ok := e.Value().AsFloat64OK()
			if !ok {
				v = "?"
			} else {
				v = f
			}
		}
		d = append(d, bson.E{Key: e.Key(), Value: v})
	}
	b, _ := json.Marshal(orderedJSON(d))
	return string(b)
}

// Snapshot is what incident_snapshot shows of a deployment, as it is now.
type Snapshot struct {
	// Ops are the 10 longest operations and open transactions of 10 seconds or more.
	Ops []Op `json:"ops"`
	// Waiting is how many of them wait for a lock.
	Waiting int `json:"waiting_for_lock"`
	// Lagging are the members more than 10 seconds behind the primary, or unhealthy.
	Lagging []Member `json:"lagging,omitempty"`
	// Scans are the collections that operations running now read whole
	// (COLLSCAN), however young the operations are.
	Scans []Scan `json:"collscans,omitempty"`
	// SampleSeconds is the time Busy was measured over.
	SampleSeconds float64 `json:"sample_seconds,omitempty"`
	// Busy are the 5 collections the server spent the most time on in the
	// sample. Those under 1% of it are left out.
	Busy []Busy `json:"busy"`
	// BusyNote is why Busy could not be measured.
	BusyNote string `json:"busy_note,omitempty"`
	Note     string `json:"note,omitempty"`
}

// Scan is how many running operations read one collection whole.
type Scan struct {
	NS  string `json:"ns"`
	Ops int    `json:"ops"`
}

// Rows is the number of operations, members and collections.
func (s Snapshot) Rows() int { return len(s.Ops) + len(s.Lagging) + len(s.Scans) + len(s.Busy) }

// Masked is zero, as for the tools it comes from.
func (Snapshot) Masked() int { return 0 }

// IDKeys keeps operation and connection ids out of masking.
func (Snapshot) IDKeys() []string { return []string{"opid", "connection_id"} }

func (t *tools) snapshot(ctx context.Context, d *Deployment) (Snapshot, error) {
	// top waits for the sample while the rest is read.
	window := t.s.SampleWindow()
	var busy []Busy
	busyErr := d.need("top")
	done := make(chan struct{})
	go func() {
		defer close(done)
		if busyErr == nil {
			busy, busyErr = d.busy(ctx, window)
		}
	}()
	defer func() { <-done }()

	ops, err := d.ops(ctx, 10, 10)
	if err != nil {
		return Snapshot{}, err
	}
	s := Snapshot{Ops: ops.Ops, Busy: []Busy{}}
	young, err := d.ops(ctx, 0, scanOps)
	if err != nil {
		return Snapshot{}, err
	}
	s.Scans = scans(young.Ops)
	<-done
	if busyErr != nil {
		s.BusyNote = busyErr.Error()
	} else {
		s.SampleSeconds = window.Seconds()
		s.Busy = notable(busy, window)
	}
	for _, o := range ops.Ops {
		if o.WaitingForLock {
			s.Waiting++
		}
	}
	if !d.can["replSetGetStatus"] {
		return s, nil
	}
	rep, err := d.replication(ctx)
	if err != nil {
		s.Note = "replication unknown: " + err.Error()
		return s, nil
	}
	for _, m := range rep.Members {
		if !m.Healthy || m.LagSeconds > 10 {
			s.Lagging = append(s.Lagging, m)
		}
	}
	return s, nil
}

// scanOps is how many running operations the snapshot looks at for scans.
const scanOps = 1000

// scans counts the operations that read a collection whole, by collection, the
// most first.
func scans(ops []Op) []Scan {
	n := map[string]int{}
	for _, o := range ops {
		if o.PlanSummary == "COLLSCAN" && o.NS != "" {
			n[o.NS]++
		}
	}
	out := make([]Scan, 0, len(n))
	for ns, c := range n {
		out = append(out, Scan{NS: ns, Ops: c})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Ops != out[j].Ops {
			return out[i].Ops > out[j].Ops
		}
		return out[i].NS < out[j].NS
	})
	return out[:min(len(out), 5)]
}

// notable keeps the 5 busiest collections that took 1% of the window or more.
func notable(all []Busy, window time.Duration) []Busy {
	least := float64(window.Milliseconds()) / 100
	all = slices.DeleteFunc(all, func(b Busy) bool { return b.TimeMS < least })
	return all[:min(len(all), 5)]
}
