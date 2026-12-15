package mongodb

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.yaml.in/yaml/v3"

	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// Named is a named query that passed its checks at start.
type Named struct {
	config.MongoQuery
	d        *Deployment
	patterns []*regexp.Regexp
	// Scans are the collections the plan reads whole, with their size.
	Scans []string
}

// forbidden are the stages and operators a named query may not use: they
// write, run JavaScript, or never end.
var forbidden = map[string]string{
	"$out": "writes", "$merge": "writes", "$where": "runs JavaScript", "$function": "runs JavaScript",
	"$accumulator": "runs JavaScript", "$changeStream": "waits for changes and never ends",
}

// Prepare checks the named queries of d without running them: no stage that
// writes or runs JavaScript, every $param declared and every param used, the
// collection there and readable, and no collection over maxScan documents
// read whole unless the query allows it. Plans come from explain with
// placeholder values, which give the same plan shape as real ones.
func (d *Deployment) Prepare(ctx context.Context, queries []config.MongoQuery, maxScan int64) ([]*Named, error) {
	var out []*Named
	for _, q := range queries {
		n, err := d.prepare(ctx, q, maxScan)
		if err != nil {
			return nil, fmt.Errorf("mongodb %s: query %s: %w", d.Name, q.Name, err)
		}
		out = append(out, n)
	}
	return out, nil
}

func (d *Deployment) prepare(ctx context.Context, q config.MongoQuery, maxScan int64) (*Named, error) {
	n := &Named{MongoQuery: q, d: d}
	for _, p := range q.Params {
		var re *regexp.Regexp
		if p.Pattern != "" {
			re = regexp.MustCompile(p.Pattern) // checked with the config
		}
		n.patterns = append(n.patterns, re)
	}
	placeholders := map[string]any{}
	for _, p := range q.Params {
		placeholders[p.Name] = placeholder(p.Type)
	}
	cmd, used, err := n.command(placeholders, 1)
	if err != nil {
		return nil, err
	}
	for _, p := range q.Params {
		if !used[p.Name] {
			return nil, fmt.Errorf("param %s is declared and not used as {$param: %s}", p.Name, p.Name)
		}
	}
	if err := d.guard.err(); err != nil {
		return nil, err
	}
	db := d.client.Database(q.Database)
	names, err := db.ListCollectionNames(ctx, bson.D{{Key: "name", Value: q.Collection}})
	if err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("no collection %s.%s", q.Database, q.Collection)
	}
	var plan bson.Raw
	if err := db.RunCommand(ctx, bson.D{{Key: "explain", Value: cmd}, {Key: "verbosity", Value: "queryPlanner"}}).Decode(&plan); err != nil {
		return nil, err
	}
	colls := scanned(plan, q.Collection)
	if p, ok := cmdValue(cmd, "pipeline"); ok {
		joins, err := d.joinScans(ctx, db, p.(bson.A))
		if err != nil {
			return nil, err
		}
		for _, c := range joins {
			if !slices.Contains(colls, c) {
				colls = append(colls, c)
			}
		}
	}
	var problems []string
	for _, coll := range colls {
		docs, err := db.Collection(coll).EstimatedDocumentCount(ctx)
		if err != nil {
			return nil, err
		}
		scan := fmt.Sprintf("%s.%s (about %d documents)", q.Database, coll, docs)
		n.Scans = append(n.Scans, scan)
		if docs > maxScan && q.AllowScan == "" {
			problems = append(problems, scan)
		}
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("the plan reads %s whole (COLLSCAN), more than max_scan_docs %d: add an index, narrow the query, or set allow_scan with the reason", strings.Join(problems, ", "), maxScan)
	}
	return n, d.guard.err()
}

// scanned are the collections a plan reads whole: COLLSCAN reads the query's
// own, and a nested loop lookup reads the foreign one for every document.
func scanned(plan bson.Raw, own string) []string {
	var out []string
	add := func(c string) {
		if !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	var walk func(doc bson.Raw)
	walk = func(doc bson.Raw) {
		elems, _ := doc.Elements()
		stage, strategy, foreign := "", "", ""
		for _, e := range elems {
			switch e.Key() {
			case "rejectedPlans", "slotBasedPlan":
				continue
			case "stage":
				stage, _ = e.Value().StringValueOK()
			case "strategy":
				strategy, _ = e.Value().StringValueOK()
			case "foreignCollection":
				foreign, _ = e.Value().StringValueOK()
			}
			switch e.Value().Type {
			case bson.TypeEmbeddedDocument:
				walk(e.Value().Document())
			case bson.TypeArray:
				vals, _ := e.Value().Array().Values()
				for _, v := range vals {
					if d, ok := v.DocumentOK(); ok {
						walk(d)
					}
				}
			}
		}
		switch {
		case stage == "COLLSCAN":
			add(own)
		case stage == "EQ_LOOKUP" && strategy == "NestedLoopJoin" && foreign != "":
			_, coll, _ := strings.Cut(foreign, ".")
			add(coll)
		}
	}
	walk(plan)
	return out
}

func cmdValue(cmd bson.D, key string) (any, bool) {
	for _, e := range cmd {
		if e.Key == key {
			return e.Value, true
		}
	}
	return nil, false
}

// joinScans are the collections that stages joining other collections read
// whole. The plan does not show it reliably: the classic engine runs $lookup
// after the plan, so the stage is checked itself. $lookup and $graphLookup
// must join on a field the other collection has an index on; a $lookup with
// only a pipeline, and $unionWith, read the other collection whole.
func (d *Deployment) joinScans(ctx context.Context, db *mongo.Database, pipeline bson.A) ([]string, error) {
	var out []string
	add := func(c string) {
		if !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	var walk func(p bson.A) error
	walk = func(p bson.A) error {
		for _, st := range p {
			stage, ok := st.(bson.D)
			if !ok || len(stage) != 1 {
				continue
			}
			spec, _ := stage[0].Value.(bson.D)
			get := func(k string) string { v, _ := cmdValue(spec, k); s, _ := v.(string); return s }
			if sub, ok := cmdValue(spec, "pipeline"); ok {
				if a, ok := sub.(bson.A); ok {
					if err := walk(a); err != nil {
						return err
					}
				}
			}
			var from, field string
			switch stage[0].Key {
			case "$lookup":
				from, field = get("from"), get("foreignField")
				if field == "" {
					add(from)
					continue
				}
			case "$graphLookup":
				from, field = get("from"), get("connectToField")
			case "$unionWith":
				if s, ok := stage[0].Value.(string); ok {
					add(s)
				} else {
					add(get("coll"))
				}
				continue
			case "$facet":
				for _, f := range spec {
					if a, ok := f.Value.(bson.A); ok {
						if err := walk(a); err != nil {
							return err
						}
					}
				}
				continue
			default:
				continue
			}
			ok, err := indexed(ctx, db.Collection(from), field)
			if err != nil {
				return fmt.Errorf("%s from %s: %w", stage[0].Key, from, err)
			}
			if !ok {
				add(from)
			}
		}
		return nil
	}
	return out, walk(pipeline)
}

// indexed reports whether an index that is not partial starts with field.
func indexed(ctx context.Context, c *mongo.Collection, field string) (bool, error) {
	if field == "_id" {
		return true, nil
	}
	cur, err := c.Indexes().List(ctx)
	if err != nil {
		return false, err
	}
	var specs []struct {
		Key     bson.D   `bson:"key"`
		Partial bson.Raw `bson:"partialFilterExpression"`
	}
	if err := cur.All(ctx, &specs); err != nil {
		return false, err
	}
	for _, s := range specs {
		if len(s.Key) > 0 && s.Key[0].Key == field && len(s.Partial) == 0 {
			return true, nil
		}
	}
	return false, nil
}

func placeholder(typ string) any {
	switch typ {
	case "int":
		return int64(0)
	case "number":
		return 0.0
	case "bool":
		return false
	case "time":
		return time.Unix(0, 0).UTC()
	case "objectid":
		return bson.NilObjectID
	case "uuid":
		return bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}
	}
	return ""
}

// command builds the find or aggregate with args in place of {$param: name},
// asking for at most limit documents.
func (n *Named) command(args map[string]any, limit int) (bson.D, map[string]bool, error) {
	used := map[string]bool{}
	b := func(node *yaml.Node) (any, error) { return build(node, args, used) }
	if n.Pipeline.Kind != 0 {
		p, err := b(&n.Pipeline)
		if err != nil {
			return nil, nil, err
		}
		pipeline := append(p.(bson.A), bson.D{{Key: "$limit", Value: limit}})
		return bson.D{{Key: "aggregate", Value: n.Collection}, {Key: "pipeline", Value: pipeline}, {Key: "cursor", Value: bson.D{}}}, used, nil
	}
	cmd := bson.D{{Key: "find", Value: n.Collection}}
	for _, part := range []struct {
		key  string
		node *yaml.Node
	}{{"filter", &n.Filter}, {"projection", &n.Projection}, {"sort", &n.Sort}} {
		if part.node.Kind == 0 {
			continue
		}
		v, err := b(part.node)
		if err != nil {
			return nil, nil, err
		}
		cmd = append(cmd, bson.E{Key: part.key, Value: v})
	}
	return append(cmd, bson.E{Key: "limit", Value: limit}), used, nil
}

// build turns a YAML node into BSON, keeping the order of keys.
func build(n *yaml.Node, args map[string]any, used map[string]bool) (any, error) {
	switch n.Kind {
	case yaml.DocumentNode:
		return build(n.Content[0], args, used)
	case yaml.AliasNode:
		return build(n.Alias, args, used)
	case yaml.SequenceNode:
		a := bson.A{}
		for _, c := range n.Content {
			v, err := build(c, args, used)
			if err != nil {
				return nil, err
			}
			a = append(a, v)
		}
		return a, nil
	case yaml.MappingNode:
		d := bson.D{}
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i].Value
			if why, ok := forbidden[k]; ok {
				return nil, fmt.Errorf("line %d: %s %s", n.Content[i].Line, k, why)
			}
			if k == "$param" {
				name := n.Content[i+1].Value
				v, ok := args[name]
				switch {
				case len(n.Content) != 2:
					return nil, fmt.Errorf("line %d: {$param: %s} must be alone in its map", n.Line, name)
				case !ok:
					return nil, fmt.Errorf("line %d: $param %s is not declared in params", n.Line, name)
				}
				used[name] = true
				return v, nil
			}
			v, err := build(n.Content[i+1], args, used)
			if err != nil {
				return nil, err
			}
			d = append(d, bson.E{Key: k, Value: v})
		}
		return d, nil
	}
	var v any
	switch n.Tag {
	case "!!int":
		i, err := strconv.ParseInt(n.Value, 0, 64)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", n.Line, err)
		}
		v = i
	case "!!float":
		f, err := strconv.ParseFloat(n.Value, 64)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", n.Line, err)
		}
		v = f
	case "!!bool":
		v = n.Value == "true"
	case "!!null":
		v = nil
	default:
		v = n.Value
	}
	return v, nil
}

// RegisterNamed adds a tool for each named query.
func RegisterNamed(s *server.Server, queries []*Named) {
	for _, n := range queries {
		schema := &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{}, Required: []string{}}
		for _, p := range n.Params {
			schema.Properties[p.Name] = paramSchema(p)
			schema.Required = append(schema.Required, p.Name)
		}
		desc := strings.TrimSpace(n.Description) + fmt.Sprintf(" A query on MongoDB deployment %s, collection %s.%s, written by the operator; returns at most %d documents.",
			n.d.Name, n.Database, n.Collection, s.Limits().Rows)
		server.Add(s, &mcp.Tool{Name: n.Name, Description: desc, InputSchema: schema}, func(ctx context.Context, in map[string]any) (NamedResult, error) {
			return n.run(ctx, in, s.Limits().Rows)
		})
	}
}

func paramSchema(p config.Param) *jsonschema.Schema {
	s := &jsonschema.Schema{Description: p.Description}
	switch p.Type {
	case "string":
		s.Type, s.Pattern = "string", p.Pattern
	case "int":
		s.Type = "integer"
	case "number":
		s.Type = "number"
	case "bool":
		s.Type = "boolean"
	case "uuid":
		s.Type, s.Format = "string", "uuid"
	case "time":
		s.Type, s.Format = "string", "date-time"
	case "objectid":
		s.Type, s.Pattern = "string", "^[0-9a-fA-F]{24}$"
	}
	return s
}

// NamedResult is the answer of a named query.
type NamedResult struct {
	Source    string           `json:"source"`
	Documents []map[string]any `json:"documents"`
	// More is true when the query found more documents than the limit.
	More bool `json:"more,omitempty"`
}

// Rows is the number of documents.
func (r NamedResult) Rows() int { return len(r.Documents) }

// Masked is zero: the server masks the values.
func (NamedResult) Masked() int { return 0 }

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}$`)

func (n *Named) args(in map[string]any) (map[string]any, error) {
	args := map[string]any{}
	for i, p := range n.Params {
		v, ok := in[p.Name]
		if !ok || v == nil {
			return nil, fmt.Errorf("%s is required", p.Name)
		}
		bad := fmt.Errorf("%s must be %s", p.Name, p.Type)
		s, isString := v.(string)
		f, isNumber := v.(float64)
		switch p.Type {
		case "string":
			if !isString {
				return nil, bad
			}
			if re := n.patterns[i]; re != nil && !re.MatchString(s) {
				return nil, fmt.Errorf("%s must match %s", p.Name, p.Pattern)
			}
			args[p.Name] = s
		case "int":
			if !isNumber || f != math.Trunc(f) {
				return nil, bad
			}
			args[p.Name] = int64(f)
		case "number":
			if !isNumber {
				return nil, bad
			}
			args[p.Name] = f
		case "bool":
			b, ok := v.(bool)
			if !ok {
				return nil, bad
			}
			args[p.Name] = b
		case "time":
			t, err := time.Parse(time.RFC3339, s)
			if !isString || err != nil {
				return nil, fmt.Errorf("%s must be a time such as 2026-12-15T09:30:00Z", p.Name)
			}
			args[p.Name] = t
		case "objectid":
			id, err := bson.ObjectIDFromHex(s)
			if !isString || err != nil {
				return nil, bad
			}
			args[p.Name] = id
		case "uuid":
			if !isString || !uuidRe.MatchString(s) {
				return nil, bad
			}
			raw, _ := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
			args[p.Name] = bson.Binary{Subtype: bson.TypeBinaryUUID, Data: raw}
		}
	}
	return args, nil
}

func (n *Named) run(ctx context.Context, in map[string]any, limit int) (NamedResult, error) {
	args, err := n.args(in)
	if err != nil {
		return NamedResult{}, err
	}
	cmd, _, err := n.command(args, limit+1)
	if err != nil {
		return NamedResult{}, err
	}
	if err := n.d.guard.err(); err != nil {
		return NamedResult{}, err
	}
	cur, err := n.d.client.Database(n.Database).RunCommandCursor(ctx, cmd)
	if err != nil {
		return NamedResult{}, err
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	r := NamedResult{Source: n.d.Name, Documents: []map[string]any{}}
	for cur.Next(ctx) {
		if len(r.Documents) == limit {
			r.More = true
			break
		}
		r.Documents = append(r.Documents, plain(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: cur.Current}).(map[string]any))
	}
	if err := cur.Err(); err != nil {
		return NamedResult{}, err
	}
	return r, n.d.guard.err()
}

// plain turns a BSON value into a value fit for JSON: ObjectIDs as hex,
// dates as RFC 3339, decimals and 64-bit integers past 2^53 as strings, so no
// digit is lost.
func plain(v bson.RawValue) any {
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		m := map[string]any{}
		elems, _ := v.Document().Elements()
		for _, e := range elems {
			m[e.Key()] = plain(e.Value())
		}
		return m
	case bson.TypeArray:
		vals, _ := v.Array().Values()
		a := make([]any, 0, len(vals))
		for _, x := range vals {
			a = append(a, plain(x))
		}
		return a
	case bson.TypeString:
		return v.StringValue()
	case bson.TypeInt32:
		return v.Int32()
	case bson.TypeInt64:
		if i := v.Int64(); i > -1<<53 && i < 1<<53 {
			return i
		}
		return strconv.FormatInt(v.Int64(), 10)
	case bson.TypeDouble:
		return v.Double()
	case bson.TypeDecimal128:
		return v.Decimal128().String()
	case bson.TypeBoolean:
		return v.Boolean()
	case bson.TypeNull, bson.TypeUndefined:
		return nil
	case bson.TypeObjectID:
		return v.ObjectID().Hex()
	case bson.TypeDateTime:
		return v.Time().UTC().Format(time.RFC3339Nano)
	case bson.TypeTimestamp:
		t, _ := v.Timestamp()
		return time.Unix(int64(t), 0).UTC().Format(time.RFC3339)
	case bson.TypeBinary:
		sub, data := v.Binary()
		if sub == bson.TypeBinaryUUID && len(data) == 16 {
			return fmt.Sprintf("%x-%x-%x-%x-%x", data[0:4], data[4:6], data[6:8], data[8:10], data[10:16])
		}
		return "base64:" + base64.StdEncoding.EncodeToString(data)
	}
	return v.String()
}
