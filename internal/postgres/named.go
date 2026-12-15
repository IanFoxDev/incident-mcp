package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// Named is a named query that passed its checks at start.
type Named struct {
	config.Query
	db       *DB
	patterns []*regexp.Regexp
	// Scans are the tables the plan reads whole, with their size.
	Scans []string
}

// The type OIDs a declared param type accepts.
var paramOIDs = map[string][]uint32{
	"int":    {pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.NumericOID},
	"number": {pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.Float4OID, pgtype.Float8OID, pgtype.NumericOID},
	"bool":   {pgtype.BoolOID},
	"uuid":   {pgtype.UUIDOID},
	"time":   {pgtype.TimestamptzOID, pgtype.TimestampOID, pgtype.DateOID},
}

// typed are the OIDs a string param may not stand for: a string there would
// be parsed by the server, and the declared type should say so.
var typed = func() []uint32 {
	var all []uint32
	for _, o := range paramOIDs {
		all = append(all, o...)
	}
	return all
}()

var firstWord = regexp.MustCompile(`^(?i)(?:\s|--[^\n]*\n|/\*.*?\*/)*([a-z]+)`)

// Prepare checks the named queries of d without running them: each must be
// one statement that only reads, take params of the declared types, and not
// read a table larger than maxScan rows whole unless it allows it. The plan
// checked is the generic one, built for any value of the params.
func (d *DB) Prepare(ctx context.Context, queries []config.Query, maxScan int64) ([]*Named, error) {
	var out []*Named
	for _, q := range queries {
		n, err := d.prepare(ctx, q, maxScan)
		if err != nil {
			return nil, fmt.Errorf("postgres %s: query %s: %w", d.Name, q.Name, err)
		}
		out = append(out, n)
	}
	return out, nil
}

func (d *DB) prepare(ctx context.Context, q config.Query, maxScan int64) (*Named, error) {
	// A closing semicolon would end the subquery the limit is put around.
	q.SQL = strings.TrimRight(strings.TrimSpace(q.SQL), "; \n\t")
	m := firstWord.FindStringSubmatch(q.SQL)
	if m == nil || !slices.Contains([]string{"select", "with", "values", "table"}, strings.ToLower(m[1])) {
		return nil, errors.New("must start with SELECT, WITH, VALUES or TABLE")
	}
	n := &Named{Query: q, db: d}
	for _, p := range q.Params {
		var re *regexp.Regexp
		if p.Pattern != "" {
			re = regexp.MustCompile(p.Pattern) // checked with the config
		}
		n.patterns = append(n.patterns, re)
	}
	err := d.read(ctx, func(tx pgx.Tx) error {
		const stmt = "incident_mcp_check"
		desc, err := tx.Conn().Prepare(ctx, stmt, q.SQL)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Conn().Deallocate(context.WithoutCancel(ctx), stmt) }()
		if len(desc.ParamOIDs) != len(q.Params) {
			return fmt.Errorf("the sql uses %d params ($1..$%d) and %d are declared", len(desc.ParamOIDs), len(desc.ParamOIDs), len(q.Params))
		}
		for i, p := range q.Params {
			oid := desc.ParamOIDs[i]
			ok := slices.Contains(paramOIDs[p.Type], oid)
			if p.Type == "string" {
				ok = !slices.Contains(typed, oid)
			}
			if !ok {
				return fmt.Errorf("param %s is declared %s, and the sql uses $%d as %s: declare the matching type or cast $%d", p.Name, p.Type, i+1, typeName(tx, oid), i+1)
			}
		}
		if len(desc.Fields) == 0 {
			return errors.New("returns no columns")
		}
		// force_generic_plan makes EXPLAIN EXECUTE plan without the values, as
		// EXPLAIN (GENERIC_PLAN) does on 16 and later, and works on 14 and 15.
		if _, err := tx.Exec(ctx, "SET LOCAL plan_cache_mode = force_generic_plan"); err != nil {
			return err
		}
		nulls := strings.TrimSuffix(strings.Repeat("NULL,", len(q.Params)), ",")
		exec := "EXPLAIN (FORMAT JSON, VERBOSE) EXECUTE " + stmt
		if nulls != "" {
			exec += "(" + nulls + ")"
		}
		var plan []struct {
			Plan planNode `json:"Plan"`
		}
		if err := tx.QueryRow(ctx, exec, pgx.QueryExecModeSimpleProtocol).Scan(&plan); err != nil {
			return err
		}
		if len(plan) == 0 {
			return errors.New("no plan")
		}
		var problems []string
		for _, node := range plan[0].Plan.walk() {
			switch node.Type {
			case "ModifyTable":
				return errors.New("the plan writes")
			case "LockRows":
				return errors.New("the plan locks rows (FOR UPDATE or FOR SHARE)")
			case "Seq Scan":
				rows, err := tableRows(ctx, tx, node.Schema, node.Relation)
				if err != nil {
					return err
				}
				scan := fmt.Sprintf("%s.%s (about %d rows)", node.Schema, node.Relation, rows)
				n.Scans = append(n.Scans, scan)
				if rows > maxScan && q.AllowScan == "" {
					problems = append(problems, scan)
				}
			}
		}
		if len(problems) > 0 {
			return fmt.Errorf("the plan reads %s whole, more than max_scan_rows %d: add an index, narrow the query, or set allow_scan with the reason", strings.Join(problems, ", "), maxScan)
		}
		return nil
	})
	return n, err
}

// planNode is a node of EXPLAIN (FORMAT JSON).
type planNode struct {
	Type     string     `json:"Node Type"`
	Relation string     `json:"Relation Name"`
	Schema   string     `json:"Schema"`
	Plans    []planNode `json:"Plans"`
}

func (p planNode) walk() []planNode {
	out := []planNode{p}
	for _, c := range p.Plans {
		out = append(out, c.walk()...)
	}
	return out
}

// tableRows is the planner's estimate of a table's rows, which it makes from
// the table's size even when the table was never analyzed.
func tableRows(ctx context.Context, tx pgx.Tx, schema, table string) (int64, error) {
	var plan []struct {
		Plan struct {
			Rows float64 `json:"Plan Rows"`
		} `json:"Plan"`
	}
	q := "EXPLAIN (FORMAT JSON) SELECT FROM ONLY " + pgx.Identifier{schema, table}.Sanitize()
	if err := tx.QueryRow(ctx, q, pgx.QueryExecModeSimpleProtocol).Scan(&plan); err != nil {
		return 0, err
	}
	if len(plan) == 0 {
		return 0, nil
	}
	return int64(plan[0].Plan.Rows), nil
}

func typeName(tx pgx.Tx, oid uint32) string {
	if t, ok := tx.Conn().TypeMap().TypeForOID(oid); ok {
		return t.Name
	}
	return "type " + strconv.FormatUint(uint64(oid), 10)
}

// RegisterNamed adds a tool for each named query.
func RegisterNamed(s *server.Server, queries []*Named) {
	for _, n := range queries {
		schema := &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{}, Required: []string{}}
		for _, p := range n.Params {
			schema.Properties[p.Name] = paramSchema(p)
			schema.Required = append(schema.Required, p.Name)
		}
		desc := strings.TrimSpace(n.Description) + fmt.Sprintf(" A query on PostgreSQL database %s written by the operator; returns at most %d rows.", n.db.Name, s.Limits().Rows)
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
	}
	return s
}

// NamedResult is the answer of a named query.
type NamedResult struct {
	Source  string           `json:"source"`
	Records []map[string]any `json:"rows"`
	// More is true when the query returned more rows than the limit.
	More bool `json:"more,omitempty"`
	ids  []string
}

// Rows is the number of rows.
func (r NamedResult) Rows() int { return len(r.Records) }

// Masked is zero: the server masks the values.
func (NamedResult) Masked() int { return 0 }

// IDKeys keeps bigint and uuid columns out of masking: they are ids.
func (r NamedResult) IDKeys() []string { return r.ids }

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}$`)

func (n *Named) args(in map[string]any) ([]any, error) {
	var args []any
	for i, p := range n.Params {
		v, ok := in[p.Name]
		if !ok || v == nil {
			return nil, fmt.Errorf("%s is required", p.Name)
		}
		bad := fmt.Errorf("%s must be %s", p.Name, p.Type)
		switch p.Type {
		case "string":
			s, ok := v.(string)
			if !ok {
				return nil, bad
			}
			if re := n.patterns[i]; re != nil && !re.MatchString(s) {
				return nil, fmt.Errorf("%s must match %s", p.Name, p.Pattern)
			}
			args = append(args, s)
		case "int":
			f, ok := v.(float64)
			if !ok || f != float64(int64(f)) {
				return nil, bad
			}
			args = append(args, int64(f))
		case "number":
			f, ok := v.(float64)
			if !ok {
				return nil, bad
			}
			args = append(args, f)
		case "bool":
			b, ok := v.(bool)
			if !ok {
				return nil, bad
			}
			args = append(args, b)
		case "uuid":
			s, ok := v.(string)
			if !ok || !uuidRe.MatchString(s) {
				return nil, bad
			}
			args = append(args, s)
		case "time":
			s, ok := v.(string)
			t, err := time.Parse(time.RFC3339, s)
			if !ok || err != nil {
				return nil, fmt.Errorf("%s must be a time such as 2026-12-15T09:30:00Z", p.Name)
			}
			args = append(args, t)
		}
	}
	return args, nil
}

func (n *Named) run(ctx context.Context, in map[string]any, limit int) (NamedResult, error) {
	args, err := n.args(in)
	if err != nil {
		return NamedResult{}, err
	}
	r := NamedResult{Source: n.db.Name, Records: []map[string]any{}}
	// The limit is outside the operator's sql, so the server stops after it.
	sql := "SELECT * FROM (\n" + n.SQL + "\n) AS q LIMIT " + strconv.Itoa(limit+1)
	err = n.db.read(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		fields := rows.FieldDescriptions()
		for _, f := range fields {
			if f.DataTypeOID == pgtype.Int8OID || f.DataTypeOID == pgtype.UUIDOID {
				r.ids = append(r.ids, f.Name)
			}
		}
		for rows.Next() {
			if len(r.Records) == limit {
				r.More = true
				break
			}
			vals, err := rows.Values()
			if err != nil {
				return err
			}
			row := map[string]any{}
			for i, f := range fields {
				row[f.Name] = jsonValue(f.DataTypeOID, vals[i])
			}
			r.Records = append(r.Records, row)
		}
		return rows.Err()
	})
	return r, err
}

// jsonValue makes a column value fit for JSON: bigints and numerics become
// strings, so no digit is lost, and uuids their text.
func jsonValue(oid uint32, v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case [16]byte:
		return fmt.Sprintf("%x-%x-%x-%x-%x", x[0:4], x[4:6], x[6:8], x[8:10], x[10:16])
	case int64:
		return strconv.FormatInt(x, 10)
	case pgtype.Numeric:
		b, err := x.MarshalJSON()
		if err != nil {
			return nil
		}
		return string(b)
	case time.Time, string, bool, int16, int32, float32, float64, map[string]any, []any:
		return x
	case []byte:
		if oid == pgtype.JSONBOID || oid == pgtype.JSONOID {
			return json.RawMessage(x)
		}
		return x
	}
	return fmt.Sprint(v)
}
